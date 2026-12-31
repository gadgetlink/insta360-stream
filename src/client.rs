//! Async client for the camera's port-6666 control/preview channel.
//!
//! # Structure
//!
//! A connection consists of two parts:
//!
//! - [`Camera`]: the handle the user holds. It has methods like
//!   [`Camera::start_live_stream`], but does not touch the socket itself.
//! - a background task (the private function `run_connection`), started by [`Camera::connect`].
//!   It is the only owner of the socket and does everything that has to
//!   happen continuously: reading frames, sending keepalives, polling the
//!   camera during a stream, and delivering responses and stream data.
//!
//! The two communicate only through channels (queues between tasks):
//!
//! ```text
//!   Camera ── Control (mpsc) ──────────────► background task ◄──► socket ◄──► camera
//!     ▲                                           │
//!     └──── Response (oneshot, one per request) ──┤
//!                                                 ├── StreamPacket (mpsc) ──► stream receiver
//!                                                 └── Response (mpsc) ──────► notification receiver
//! ```
//!
//! Why a separate task? The socket has to be read, written to every 2 s
//! (keepalive) and written to whenever the user sends a command — all at the
//! same time. Giving the socket a single owner avoids any sharing or locking;
//! everyone else just sends messages to that owner.
//!
//! # Lifetime
//!
//! Dropping the [`Camera`] closes its `Control` channel. The background task
//! notices, ends, and thereby closes the socket. When the connection ends for
//! any other reason (camera off, Wi-Fi lost, ...), the task ends as well and
//! the stream and notification receivers return `None`.

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout};
use tokio_util::codec::Framed;
use tracing::{debug, info, trace, warn};

use crate::messages::StartLiveStream;
use crate::protocol::{InstaCodec, Packet, cmd, code};

/// How often a keepalive frame is sent (the official app uses 2 s).
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(2);

/// If no frame at all arrives from the camera for this long, the connection
/// is considered dead and closed. During a stream frames arrive many times
/// per second, and even when idle the camera sends keepalives every 2 s, so
/// 10 s of silence means something is wrong.
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);

/// Pause between setup commands.
///
/// Observed on the X5: if the commands before `START_LIVE_STREAM` are sent
/// in one burst, the camera acknowledges all of them but never starts the
/// video encoder. With ~80 ms between them it works.
pub const COMMAND_PACING: Duration = Duration::from_millis(80);

/// How long to wait for the answer to the `STOP_LIVE_STREAM` that follows an
/// unanswered `START_LIVE_STREAM`. The X5 needs up to 0.4 s.
const STOP_AFTER_TIMEOUT: Duration = Duration::from_secs(1);

/// Everything that can go wrong in this module.
///
/// Callers can `match` on the variants to react differently, e.g. retry on
/// [`Error::Timeout`] but give up on [`Error::Rejected`].
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Network error from the operating system (connection refused, reset,
    /// no route to host, ...).
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// The camera sent data that does not fit the frame format
    /// (see [`crate::protocol::CodecError`]).
    #[error("protocol error: {0}")]
    Codec(#[from] crate::protocol::CodecError),
    /// Something did not happen in time. The text says what was being
    /// waited for ("TCP connect", "sync handshake", "command response",
    /// "camera stopped responding").
    #[error("timed out: {0}")]
    Timeout(&'static str),
    /// The connection is gone: the camera closed it, or the background task
    /// has ended for another reason.
    #[error("connection to camera closed")]
    Closed,
    /// The camera answered a command with a code other than `200 OK`.
    /// `cmd` is the command, `code` the response code, `body` the
    /// (protobuf) payload of the response, which may contain details.
    #[error("camera answered command {cmd} with code {code}")]
    Rejected { cmd: u16, code: u16, body: Bytes },
}

/// Shorthand: `Result<T>` in this module means `Result<T, client::Error>`.
pub type Result<T> = std::result::Result<T, Error>;

/// A response to a command, or a notification the camera sent on its own.
#[derive(Debug, Clone)]
pub struct Response {
    /// Response code, see [`crate::protocol::code`]: `200` = OK, `500` =
    /// error, ≥ `0x2000` = notification.
    pub code: u16,
    /// Sequence number. For a response it equals the sequence number of
    /// the command it answers.
    pub seq: u32,
    /// Protobuf body of the response. Often empty; not decoded by this
    /// library yet.
    pub body: Bytes,
}

/// One stream frame from the camera, as delivered by the stream receiver.
///
/// For video, concatenating the `data` of all packets with
/// `subtype == STREAM_VIDEO` in arrival order gives a valid H.264 Annex-B
/// stream that decoders like ffmpeg can play. A single packet is not
/// necessarily one complete video picture.
#[derive(Debug, Clone)]
pub struct StreamPacket {
    /// Sub type of the stream frame; [`crate::protocol::STREAM_VIDEO`] is
    /// video, other values are other data (e.g. gyroscope).
    pub subtype: u8,
    /// Raw header bytes 3..12 of the frame (sub type, timestamp, flags; only
    /// partially understood). See [`crate::protocol::Packet::Stream`].
    pub header: [u8; 9],
    /// Payload. For video a piece of the H.264 Annex-B stream.
    pub data: Bytes,
}

/// Settings of a [`Camera`] connection.
///
/// `Config::default()` gives values that work with the X5. Change single
/// fields with `Config { request_timeout: ..., ..Config::default() }`.
#[derive(Debug, Clone)]
pub struct Config {
    /// Maximum time for establishing the TCP connection, and separately for
    /// the sync handshake. Default 5 s.
    pub connect_timeout: Duration,
    /// Maximum time to wait for the response to a command. Default 5 s.
    pub request_timeout: Duration,
    /// While a live stream is running, a status query is sent this often
    /// with an incrementing sequence number. Without that the camera stops
    /// sending video after a few seconds. Default 1 s.
    pub stream_poll_interval: Duration,
    /// How many stream packets may wait in the stream receiver's queue. If
    /// the user's code reads slower than the camera sends, packets beyond
    /// this number are dropped (with a warning in the log). They are not
    /// held back, because that would also hold back keepalives and the
    /// camera would end the session. Default 4096.
    pub stream_buffer: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(5),
            stream_poll_interval: Duration::from_millis(1000),
            stream_buffer: 4096,
        }
    }
}

/// Messages from the [`Camera`] handle to the background task.
enum Control {
    /// "Send this command and give me the response."
    /// `reply` is the sending end of a one-shot channel; the task stores it
    /// until the response with the matching sequence number arrives and then
    /// sends the response through it.
    Request {
        code: u16,
        body: Bytes,
        reply: oneshot::Sender<Response>,
    },
    /// "A live stream is running / has stopped." While `true`, the task
    /// sends the status polls that keep the stream alive.
    SetStreaming(bool),
}

/// Handle to a connected camera.
///
/// Created by [`Camera::connect`]. All methods take `&self`, so the handle
/// can be used from several places at once (e.g. wrapped in an `Arc`).
///
/// Dropping it closes the connection: the background task notices that the
/// handle is gone and ends. Call [`Camera::stop_live_stream`] before if the
/// camera should stop streaming cleanly.
pub struct Camera {
    /// Sending end of the channel to the background task.
    ctrl: mpsc::Sender<Control>,
    /// Kept for `request_timeout`.
    config: Config,
}

impl Camera {
    /// Connects to the camera and performs the sync handshake.
    ///
    /// - `addr`: address of the camera, normally
    ///   [`crate::protocol::DEFAULT_ADDR`] (`"192.168.42.1:6666"`). Anything
    ///   tokio can resolve is accepted, e.g. a string or a `SocketAddr`.
    /// - `config`: timeouts etc., usually `Config::default()`.
    ///
    /// The computer must already be connected to the camera's Wi-Fi hotspot
    /// (see [`crate::wifi`]).
    ///
    /// Steps:
    /// 1. open the TCP connection (fails after `connect_timeout`),
    /// 2. send sync and a first keepalive,
    /// 3. wait for the camera to echo the sync (fails after another
    ///    `connect_timeout`),
    /// 4. start the background task.
    ///
    /// Returns three things:
    /// - the [`Camera`] handle for sending commands,
    /// - the **stream receiver**: `recv().await` returns the next
    ///   [`StreamPacket`] (video and other stream data). Nothing arrives
    ///   before [`Camera::start_live_stream`] has been called.
    /// - the **notification receiver**: responses the camera sends on its
    ///   own (code ≥ `0x2000`). Can be ignored; if it is never read, new
    ///   notifications are dropped once 64 are waiting.
    ///
    /// Both receivers return `None` once the connection is gone.
    ///
    /// Errors: [`Error::Timeout`] if the camera is unreachable or does not
    /// answer the sync, [`Error::Io`] for network errors (e.g. connection
    /// refused), [`Error::Closed`] if the camera closes the connection
    /// during the handshake.
    pub async fn connect(
        addr: impl ToSocketAddrs,
        config: Config,
    ) -> Result<(
        Camera,
        mpsc::Receiver<StreamPacket>,
        mpsc::Receiver<Response>,
    )> {
        // `timeout(...)` returns Err if the time ran out, otherwise the result
        // of `connect`, which is itself a Result. Hence the two `?`: the first
        // handles the timeout, the second the connection error.
        let sock = timeout(config.connect_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| Error::Timeout("TCP connect"))??;
        // Send small frames (commands, keepalives) immediately instead of
        // letting the OS collect them into larger TCP segments first.
        sock.set_nodelay(true)?;
        info!("TCP connected to {}", sock.peer_addr()?);

        // From here on we read and write whole `Packet`s instead of bytes.
        let mut framed = Framed::new(sock, InstaCodec);

        framed.send(Packet::Sync).await?;
        framed.send(Packet::Keepalive).await?;

        // Wait for the sync echo. Anything else arriving meanwhile is fine too
        // (keepalives / notifications), as long as the camera talks to us.
        // The deadline is fixed once, so other frames do not extend the wait.
        let deadline = Instant::now() + config.connect_timeout;
        loop {
            match timeout(
                deadline.saturating_duration_since(Instant::now()),
                framed.next(),
            )
            .await
            {
                Err(_) => return Err(Error::Timeout("sync handshake")), // time is up
                Ok(None) => return Err(Error::Closed),                  // camera closed the socket
                Ok(Some(Err(e))) => return Err(e.into()),               // read / format error
                Ok(Some(Ok(Packet::Sync))) => {
                    info!("sync handshake done");
                    break;
                }
                Ok(Some(Ok(other))) => debug!("before sync: {other:?}"),
            }
        }

        // Channels between the handle, the task and the user:
        // - ctrl:   Camera → task (commands), up to 32 waiting messages
        // - stream: task → user (stream packets), up to `stream_buffer`
        // - notify: task → user (notifications), up to 64
        // `channel` returns (sending end, receiving end).
        let (ctrl_tx, ctrl_rx) = mpsc::channel(32);
        let (stream_tx, stream_rx) = mpsc::channel(config.stream_buffer);
        let (notify_tx, notify_rx) = mpsc::channel(64);

        // Start the background task. `spawn` returns immediately; the task
        // runs concurrently until the connection ends.
        tokio::spawn(run_connection(
            framed,
            ctrl_rx,
            stream_tx,
            notify_tx,
            config.stream_poll_interval,
        ));

        Ok((
            Camera {
                ctrl: ctrl_tx,
                config,
            },
            stream_rx,
            notify_rx,
        ))
    }

    /// Sends a command and waits for the matching response, whatever its
    /// code. Use [`Camera::request`] if anything but `200 OK` should count as
    /// an error.
    ///
    /// - `code`: the command, one of [`crate::protocol::cmd`]
    /// - `body`: protobuf-encoded parameters, e.g. `Vec::new()` for none
    ///
    /// How it works: a one-shot channel is created; its sending end goes to
    /// the background task together with the command. The task assigns a
    /// sequence number, sends the command, and when the response with that
    /// number arrives, sends it through the one-shot channel. This method
    /// waits on the receiving end.
    ///
    /// Errors: [`Error::Timeout`] after `request_timeout`, [`Error::Closed`]
    /// if the connection is gone (or ends before the response arrives).
    pub async fn request_raw(&self, code: u16, body: impl Into<Bytes>) -> Result<Response> {
        let (reply, rx) = oneshot::channel();
        self.ctrl
            .send(Control::Request {
                code,
                body: body.into(),
                reply,
            })
            .await
            // Sending fails only if the task has ended.
            .map_err(|_| Error::Closed)?;
        timeout(self.config.request_timeout, rx)
            .await
            .map_err(|_| Error::Timeout("command response"))?
            // The one-shot fails if the task dropped `reply` without
            // answering, i.e. the connection ended meanwhile.
            .map_err(|_| Error::Closed)
    }

    /// Sends a command and waits for the response; anything but `200 OK` is
    /// returned as [`Error::Rejected`].
    ///
    /// Same parameters and other errors as [`Camera::request_raw`].
    pub async fn request(&self, cmd: u16, body: impl Into<Bytes>) -> Result<Response> {
        let resp = self.request_raw(cmd, body).await?;
        if resp.code != code::OK {
            return Err(Error::Rejected {
                cmd,
                code: resp.code,
                body: resp.body,
            });
        }
        Ok(resp)
    }

    /// Starts the live preview.
    ///
    /// - `params`: `Some(&StartLiveStream::default())` sends the parameters
    ///   the official app uses (resolution, bitrate, ...). `None` sends the
    ///   command without parameters, so the camera uses its own defaults.
    ///
    /// Steps:
    /// 1. query the capture status (the app does this first, too),
    /// 2. wait [`COMMAND_PACING`],
    /// 3. send `START_LIVE_STREAM` and require `200 OK`,
    /// 4. tell the background task to keep the stream alive with periodic
    ///    status polls.
    ///
    /// When this returns `Ok`, the video arrives on the stream receiver
    /// returned by [`Camera::connect`]; the first packet usually follows
    /// within milliseconds.
    ///
    /// Errors: [`Error::Rejected`] if the camera refuses (e.g. unsupported
    /// parameters), plus the errors of [`Camera::request_raw`]. If the camera
    /// does not answer `START_LIVE_STREAM` in time, it may be streaming all
    /// the same. `STOP_LIVE_STREAM` is then sent before [`Error::Timeout`] is
    /// returned, which takes up to one second longer. Whether it has worked
    /// is not reported.
    pub async fn start_live_stream(&self, params: Option<&StartLiveStream>) -> Result<()> {
        // A status query first – this mirrors the app, which never sends
        // START_LIVE_STREAM as the very first command. Its result is only
        // logged; any response code is fine.
        let status = self
            .request_raw(cmd::GET_CURRENT_CAPTURE_STATUS, Bytes::new())
            .await?;
        debug!(
            "capture status: code {} body {:02x?}",
            status.code,
            &status.body[..]
        );
        sleep(COMMAND_PACING).await;

        // `None` → empty body (`unwrap_or_default` gives an empty Vec).
        let body = params.map(|p| p.encode()).unwrap_or_default();
        debug!("START_LIVE_STREAM body {body:02x?}");
        let started = self.request(cmd::START_LIVE_STREAM, body).await;
        if let Err(Error::Timeout(_)) = started {
            self.stop_after_timeout().await;
        }
        started?;
        // If the connection died right after the OK, this fails. That is not
        // an error of the start itself: already received packets are still
        // in the stream channel, and its end (`None`) reports the disconnect.
        let _ = self.ctrl.send(Control::SetStreaming(true)).await;
        info!("live stream started");
        Ok(())
    }

    /// Sends `STOP_LIVE_STREAM` after a start that was not answered. Waits
    /// for the answer, but only briefly: if the caller drops the handle right
    /// after the error, the command could otherwise get lost.
    async fn stop_after_timeout(&self) {
        let limit = STOP_AFTER_TIMEOUT.min(self.config.request_timeout);
        debug!("start was not answered, stopping the stream");
        match timeout(limit, self.stop_live_stream()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => debug!("stopping failed: {e}"),
            Err(_) => debug!("the stop was not answered either"),
        }
    }

    /// Stops the live preview.
    ///
    /// First stops the keep-alive polls, then sends `STOP_LIVE_STREAM` and
    /// requires `200 OK`. The connection stays open; the stream can be
    /// started again with [`Camera::start_live_stream`].
    ///
    /// Stream packets already on their way may still arrive on the stream
    /// receiver afterwards.
    pub async fn stop_live_stream(&self) -> Result<()> {
        self.ctrl
            .send(Control::SetStreaming(false))
            .await
            .map_err(|_| Error::Closed)?;
        self.request(cmd::STOP_LIVE_STREAM, Bytes::new()).await?;
        info!("live stream stopped");
        Ok(())
    }
}

/// The background task: owns the socket and runs until the connection ends.
///
/// Started by [`Camera::connect`]; not called directly.
///
/// - `framed`: the socket, already wrapped so that it reads and writes
///   [`Packet`]s; the sync handshake is already done
/// - `ctrl`: receiving end for messages from the [`Camera`] handle
/// - `stream_tx`: sending end of the stream receiver's queue
/// - `notify_tx`: sending end of the notification receiver's queue
/// - `poll_every`: interval of the status polls during a stream
///
/// The core is a loop around `tokio::select!`, which waits for several
/// things at once and runs the branch of whichever happens first:
///
/// 1. **a frame from the camera** → stream packets go to `stream_tx`,
///    responses to the waiting request (looked up by sequence number),
///    notifications to `notify_tx`, keepalives are just noted;
/// 2. **a message from the handle** → send a command, or switch the stream
///    polling on/off;
/// 3. **the keepalive timer** (every 2 s) → check that the camera is still
///    alive, send a keepalive;
/// 4. **the poll timer** (only while streaming) → send a status query with a
///    new sequence number so that the camera keeps streaming.
///
/// The loop ends when the camera closes the connection, an error occurs, the
/// camera stays silent for [`IDLE_TIMEOUT`], or the [`Camera`] handle is
/// dropped. When the function returns, everything it owns is dropped: the
/// socket closes, and the stream/notification receivers return `None` once
/// they are empty. Requests still waiting get [`Error::Closed`].
///
/// The function returns nothing; how the connection ended is only logged.
async fn run_connection(
    mut framed: Framed<TcpStream, InstaCodec>,
    mut ctrl: mpsc::Receiver<Control>,
    stream_tx: mpsc::Sender<StreamPacket>,
    notify_tx: mpsc::Sender<Response>,
    poll_every: Duration,
) {
    // Sequence number for the next command. Only 24 bits are transmitted,
    // so after 0xFFFFFF it wraps around; 0 is skipped.
    let mut seq: u32 = 1;
    let mut next_seq = || {
        let s = seq;
        seq = (seq + 1) & 0x00ff_ffff; // 24 bit on the wire
        if seq == 0 {
            seq = 1;
        }
        s
    };

    // Requests waiting for their response: sequence number → where to send
    // the response.
    let mut pending: HashMap<u32, oneshot::Sender<Response>> = HashMap::new();
    // Whether a live stream is running (→ status polls are sent).
    let mut streaming = false;
    // Number of stream packets dropped because the user's code was too slow.
    let mut dropped: u64 = 0;
    // When the last frame from the camera arrived (for IDLE_TIMEOUT).
    let mut last_rx = Instant::now();

    // Timers. `interval` fires immediately once, then every period.
    // `Delay`: if a tick was missed (task busy), continue from now instead of
    // firing several ticks in quick succession to catch up.
    let mut keepalive = interval(KEEPALIVE_INTERVAL);
    keepalive.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut poll = interval(poll_every);
    poll.set_missed_tick_behavior(MissedTickBehavior::Delay);

    // The loop is wrapped in an async block that returns a `Result`, so that
    // `?` can be used inside and every way of ending is handled in one place
    // below.
    let result: Result<()> = async {
        loop {
            tokio::select! {
                // ── 1. a frame from the camera ──────────────────────────────
                incoming = framed.next() => {
                    let pkt = match incoming {
                        None => return Err(Error::Closed), // socket closed
                        Some(p) => p?,                     // read/format error
                    };
                    last_rx = Instant::now();
                    match pkt {
                        Packet::Stream { subtype, header, data } => {
                            // `try_send` never waits: if the queue is full the
                            // packet is dropped. Waiting here would also stop
                            // keepalives and the camera would end the session.
                            if stream_tx.try_send(StreamPacket { subtype, header, data }).is_err() {
                                if stream_tx.is_closed() {
                                    // The user dropped the stream receiver;
                                    // nobody wants the data. Not an error.
                                    trace!("stream receiver dropped");
                                } else {
                                    dropped += 1;
                                    // Warn at 1, 2, 4, 8, ... drops so that
                                    // the log is not flooded.
                                    if dropped.is_power_of_two() {
                                        warn!("consumer too slow, dropped {dropped} stream packets");
                                    }
                                }
                            }
                        }
                        Packet::Response { code, seq, body } => {
                            let resp = Response { code, seq, body };
                            if code >= 0x2000 {
                                // Notification the camera sent on its own.
                                // Checked before `pending`: its seq may equal
                                // that of a waiting request, but it is never
                                // the answer to one.
                                debug!("notification {code}: {:02x?}", &resp.body[..]);
                                let _ = notify_tx.try_send(resp);
                            } else if let Some(reply) = pending.remove(&seq) {
                                // Answer to a request: hand it to the waiting
                                // `request_raw`. If that has given up (timeout),
                                // sending fails, which is fine.
                                let _ = reply.send(resp);
                            } else {
                                // Answer to a status poll nobody waits for.
                                trace!("response {code} for seq {seq}");
                            }
                        }
                        Packet::Keepalive => trace!("keepalive from camera"),
                        Packet::Sync => debug!("sync from camera"),
                        other => debug!("unhandled packet {other:?}"),
                    }
                }

                // ── 2. a message from the Camera handle ─────────────────────
                c = ctrl.recv() => match c {
                    // `None`: the handle was dropped → end the connection.
                    None => {
                        debug!("camera handle dropped, closing");
                        return Ok(());
                    }
                    Some(Control::Request { code, body, reply }) => {
                        let s = next_seq();
                        // Store `reply` first, so the response is found even if
                        // it arrives very quickly.
                        pending.insert(s, reply);
                        framed.send(Packet::command(code, s, body)).await?;
                    }
                    Some(Control::SetStreaming(on)) => {
                        streaming = on;
                        // Restart the poll timer, so the first poll comes one
                        // full interval after the start, not immediately.
                        poll.reset();
                    }
                },

                // ── 3. keepalive timer ──────────────────────────────────────
                _ = keepalive.tick() => {
                    if last_rx.elapsed() > IDLE_TIMEOUT {
                        return Err(Error::Timeout("camera stopped responding"));
                    }
                    framed.send(Packet::Keepalive).await?;
                    // Housekeeping: forget requests whose caller has given up
                    // (timed out), otherwise `pending` would grow forever if
                    // the camera never answers some command.
                    pending.retain(|_, r| !r.is_closed());
                }

                // ── 4. poll timer, only while streaming ─────────────────────
                // `, if streaming` disables this branch while not streaming.
                _ = poll.tick(), if streaming => {
                    // Fire and forget: the response is ignored (see branch 1).
                    // What matters is that the camera keeps hearing commands
                    // with new sequence numbers.
                    let s = next_seq();
                    framed.send(Packet::command(cmd::GET_CURRENT_CAPTURE_STATUS, s, Bytes::new())).await?;
                }
            }
        }
    }
    .await;

    match result {
        Ok(()) => {}
        Err(Error::Closed) => info!("camera closed the connection"),
        Err(e) => warn!("connection ended: {e}"),
    }
}
