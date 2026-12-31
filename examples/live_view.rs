//! Example / test tool: live preview from an Insta360 X5.
//!
//! Shows how to use the `insta360_stream` library. Run with
//! `cargo run --example live_view -- --help`.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use clap::Parser;
use tokio::fs::File;
use tokio::io::{AsyncWrite, AsyncWriteExt, Stdout};
use tokio::process::{Child, Command};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::task::JoinHandle;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use insta360_stream::client::{Camera, Config, Response, StreamPacket};
use insta360_stream::messages::{StartLiveStream, VideoResolution};
use insta360_stream::protocol::{self, STREAM_VIDEO};
use insta360_stream::video;
use insta360_stream::wifi::{self, wifi_join};

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;

/// How many packets the recording may lag behind: about one minute, 60 MB. On
/// the X5 one packet is one picture, and it sends 30 per second.
const RECORDING_QUEUE: usize = 1800;
/// The same for the player: about two seconds, so that the view stays live.
const PLAYER_QUEUE: usize = 60;
/// How long to wait at the end for an output that no longer accepts anything,
/// and for the player to close.
const FINISH_LIMIT: Duration = Duration::from_secs(2);
/// Packets are written in pieces of this size, so that a slow output shows
/// progress within a large picture too. Keyframes of the X5 have about 200 kB.
const WRITE_CHUNK: usize = 16 * 1024;

/// Live preview from an Insta360 X5 over Wi-Fi.
///
/// Enable Wi-Fi on the camera, then e.g.:
///   export INSTA360_WIFI_PASSWORD=<password>
///   cargo run --example live_view -- --wifi --play
///   cargo run --example live_view -- --wifi -o preview.h264 --duration 30
#[derive(Parser, Debug)]
#[command(name = "live_view", version, verbatim_doc_comment)]
struct Args {
    /// Join the camera hotspot via NetworkManager first. Without SSID the
    /// strongest hotspot ending in ".OSC" is used.
    #[arg(long, value_name = "SSID", num_args = 0..=1, default_missing_value = "")]
    wifi: Option<String>,

    /// Hotspot password (shown in the camera's Wi-Fi settings). Needed with
    /// --wifi, unless the computer has joined this camera before. Better set
    /// it via the environment variable: on the command line it ends up in the
    /// shell history and is visible in the process list.
    #[arg(long, env = "INSTA360_WIFI_PASSWORD", hide_env_values = true)]
    password: Option<String>,

    /// Camera address.
    #[arg(long, default_value = protocol::DEFAULT_ADDR)]
    addr: String,

    /// Preview resolution (dual fisheye, 2:1), e.g. 1920x960, 1440x720, 3840x1920.
    #[arg(long, default_value = "1920x960")]
    resolution: VideoResolution,

    /// Preview bitrate parameter as sent to the camera.
    #[arg(long, default_value_t = 40)]
    bitrate: u32,

    /// Send START_LIVE_STREAM without parameters (camera default preview).
    #[arg(long)]
    empty_start: bool,

    /// Write the raw elementary stream to this file ("-" for stdout).
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// Pipe the stream into ffplay.
    #[arg(long)]
    play: bool,

    /// Stop after this many seconds.
    #[arg(long, value_name = "SECONDS")]
    duration: Option<u64>,

    /// Stream sub type to treat as video (0x20 on the X5).
    #[arg(long, default_value_t = STREAM_VIDEO, value_parser = parse_u8)]
    video_subtype: u8,
}

fn parse_u8(s: &str) -> Result<u8, String> {
    match s.strip_prefix("0x") {
        Some(hex) => u8::from_str_radix(hex, 16),
        None => s.parse(),
    }
    .map_err(|e| e.to_string())
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(run(args));
    // Dropping the runtime would wait for a write that never returns, e.g. to
    // a pipe that nobody reads.
    runtime.shutdown_background();
    result
}

/// Joins the hotspot if wanted, then receives the live stream until the
/// duration is reached, the user interrupts or the connection is lost.
async fn run(args: Args) -> Result<()> {
    if let Some(ssid) = &args.wifi {
        let ssid = (!ssid.is_empty()).then_some(ssid.clone());
        // A variable that is set but empty means "no password".
        let password = args.password.clone().filter(|p| !p.is_empty());
        tokio::task::spawn_blocking(move || join_camera(ssid, password.as_deref())).await??;
        // DHCP needs a moment after association.
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    let (cam, mut stream, mut notifications) = Camera::connect(&args.addr, Config::default())
        .await
        .with_context(|| {
            format!(
                "cannot reach camera at {} – connected to its Wi-Fi?",
                args.addr
            )
        })?;

    // Before the stream starts, so that a wrong path cannot interrupt it.
    let recording = match &args.output {
        Some(path) => Some(RecordingTarget::open(path).await?),
        None => None,
    };

    let params = StartLiveStream {
        resolution: args.resolution,
        video_bitrate: args.bitrate,
        ..Default::default()
    };
    cam.start_live_stream((!args.empty_start).then_some(&params))
        .await?;

    // Stop the stream in any case, also after an error.
    let mut outputs = Outputs::default();
    let received = async {
        if let Some(target) = recording {
            outputs.recording = Some(target.start().await?);
        }
        receive(&args, &mut stream, &mut notifications, &mut outputs).await
    }
    .await;
    // The library needs about 10 s to notice that the camera is gone. If the
    // duration ends before that, only the missing answer shows it.
    let stopped = cam
        .stop_live_stream()
        .await
        .context("the camera did not confirm the stop, the end of the video may be missing");

    let recorded = match outputs.recording {
        Some(recording) => finish_recording(recording).await,
        None => Ok(()),
    };
    if let Some(player) = outputs.player {
        player.finish().await;
    }
    first_error([received, recorded, stopped])
}

/// Returns the first error and logs the others, so that none is hidden.
fn first_error(results: [Result<()>; 3]) -> Result<()> {
    let mut errors = results.into_iter().filter_map(Result::err);
    let Some(first) = errors.next() else {
        return Ok(());
    };
    for error in errors {
        warn!("{error:#}");
    }
    Err(first)
}

/// Where the video goes. Each output has its own task and queue, so that one
/// that does not accept data holds up neither the other nor the main loop.
#[derive(Default)]
struct Outputs {
    recording: Option<Writer>,
    /// Started by [`receive`] as soon as the codec is known.
    player: Option<Player>,
}

/// An opened output that nothing has been written to yet.
enum RecordingTarget {
    File(File),
    Stdout(Stdout),
}

impl RecordingTarget {
    /// Opens the file, or stdout for "-". An existing file keeps its content
    /// until [`start`](Self::start): if the stream cannot be started, an old
    /// recording is not lost.
    async fn open(path: &Path) -> Result<Self> {
        if path.as_os_str() == "-" {
            return Ok(Self::Stdout(tokio::io::stdout()));
        }
        let file = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .await
            .with_context(|| format!("create {}", path.display()))?;
        Ok(Self::File(file))
    }

    /// Empties a regular file (pipes and devices have no old content) and
    /// starts the task that writes to the output.
    async fn start(self) -> Result<Writer> {
        match self {
            Self::Stdout(stdout) => Ok(Writer::spawn(stdout, RECORDING_QUEUE)),
            Self::File(file) => {
                if file.metadata().await?.is_file() {
                    file.set_len(0).await.context("empty the output file")?;
                }
                Ok(Writer::spawn(file, RECORDING_QUEUE))
            }
        }
    }
}

/// A task that writes queued data to an output.
struct Writer {
    queue: mpsc::Sender<Bytes>,
    task: JoinHandle<std::io::Result<()>>,
    /// Number of chunks written so far, see [`WRITE_CHUNK`].
    written: Arc<AtomicUsize>,
}

impl Writer {
    fn spawn(mut output: impl AsyncWrite + Unpin + Send + 'static, queue_len: usize) -> Self {
        let (queue, mut data) = mpsc::channel::<Bytes>(queue_len);
        let written = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&written);
        let task = tokio::spawn(async move {
            while let Some(data) = data.recv().await {
                for chunk in data.chunks(WRITE_CHUNK) {
                    output.write_all(chunk).await?;
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            }
            output.flush().await
        });
        Self {
            queue,
            task,
            written,
        }
    }

    /// Queues `data` without waiting. Fails if the queue is full or if
    /// writing has failed; [`finish`](Self::finish) then returns the reason.
    fn send(&self, data: &Bytes) -> Result<(), TrySendError<Bytes>> {
        self.queue.try_send(data.clone())
    }

    /// Writes what is still queued, however long that takes. Gives up and
    /// returns `None` if nothing is accepted for [`FINISH_LIMIT`], or if the
    /// user presses Ctrl+C.
    async fn finish(self) -> Option<std::io::Result<()>> {
        let Self {
            queue,
            mut task,
            written,
        } = self;
        drop(queue); // the task ends when the queue is empty
        let interrupted = tokio::signal::ctrl_c();
        tokio::pin!(interrupted);
        let mut before = written.load(Ordering::Relaxed);
        loop {
            tokio::select! {
                result = &mut task => return Some(result.unwrap_or_else(|e| Err(e.into()))),
                _ = tokio::time::sleep(FINISH_LIMIT) => {
                    let now = written.load(Ordering::Relaxed);
                    if now == before {
                        break;
                    }
                    before = now;
                }
                _ = &mut interrupted => break,
            }
        }
        task.abort();
        None
    }
}

/// Waits for the rest of the recording. Fails on write errors, or if the end
/// is missing.
async fn finish_recording(recording: Writer) -> Result<()> {
    match recording.finish().await {
        Some(result) => Ok(result?),
        None => bail!("the end of the recording is missing, the output did not accept it in time"),
    }
}

/// Queues video for the player. If the player is too slow or paused, pictures
/// are dropped up to the next parameter sets, which the X5 sends once per
/// second. Decoding can start there, so the picture stays clean.
struct PlayerInput {
    writer: Writer,
    dropping: bool,
}

impl PlayerInput {
    fn new(output: impl AsyncWrite + Unpin + Send + 'static) -> Self {
        Self {
            writer: Writer::spawn(output, PLAYER_QUEUE),
            dropping: false,
        }
    }

    /// Returns `false` if the player has been closed.
    fn send(&mut self, data: &Bytes) -> bool {
        if self.dropping && video::detect_codec(data).is_none() {
            return !self.writer.queue.is_closed();
        }
        match self.writer.send(data) {
            Ok(()) => self.dropping = false,
            Err(TrySendError::Full(_)) => {
                if !self.dropping {
                    warn!("player is paused or too slow, dropping pictures");
                }
                self.dropping = true;
            }
            Err(TrySendError::Closed(_)) => return false,
        }
        true
    }
}

/// A running ffplay.
struct Player {
    process: Child,
    input: PlayerInput,
}

impl Player {
    fn spawn(codec: video::Codec) -> Result<Self> {
        let mut process = spawn_ffplay(codec)?;
        let stdin = process.stdin.take().expect("piped stdin");
        Ok(Self {
            process,
            input: PlayerInput::new(stdin),
        })
    }

    /// Lets the player show the rest of the video and close by itself. Ends
    /// it if it does not, e.g. because it is paused, or on Ctrl+C.
    async fn finish(mut self) {
        if self.input.writer.finish().await.is_none() {
            warn!("player did not accept the rest of the video, closing it");
        } else {
            tokio::select! {
                _ = self.process.wait() => return,
                _ = tokio::time::sleep(FINISH_LIMIT) => info!("player is still open, closing it"),
                _ = tokio::signal::ctrl_c() => info!("interrupted"),
            }
        }
        let _ = self.process.kill().await;
    }
}

/// Passes the running stream on to the outputs until the duration is reached,
/// the user interrupts, the player is closed, the recording fails or the
/// connection is lost, which is an error. Never waits for an output. Does not
/// stop the stream.
async fn receive(
    args: &Args,
    stream: &mut mpsc::Receiver<StreamPacket>,
    notifications: &mut mpsc::Receiver<Response>,
    outputs: &mut Outputs,
) -> Result<()> {
    let mut codec: Option<video::Codec> = None;

    let started = Instant::now();
    let deadline = args
        .duration
        .map(|s| tokio::time::Instant::now() + Duration::from_secs(s));
    let mut stats = Stats::default();
    let mut report = tokio::time::interval(Duration::from_secs(5));
    report.tick().await;
    // Created once, so that no Ctrl+C is missed between two loop passes.
    let interrupted = tokio::signal::ctrl_c();
    tokio::pin!(interrupted);

    let result = loop {
        tokio::select! {
            pkt = stream.recv() => {
                let Some(pkt) = pkt else {
                    warn!("connection lost");
                    break Err(anyhow!("the connection to the camera was lost"));
                };
                *stats.subtypes.entry(pkt.subtype).or_default() += 1;
                if pkt.subtype != args.video_subtype {
                    continue;
                }
                stats.video_bytes += pkt.data.len() as u64;

                // Drop data until the first parameter sets so that
                // decoders start cleanly.
                if codec.is_none() {
                    match video::detect_codec(&pkt.data) {
                        Some(c) => {
                            info!("video codec: {c:?} (after {:.1?})", started.elapsed());
                            codec = Some(c);
                            if args.play {
                                outputs.player = Some(Player::spawn(c)?);
                            }
                        }
                        None => continue,
                    }
                }

                if let Some(recording) = &outputs.recording {
                    match recording.send(&pkt.data) {
                        Ok(()) => {}
                        Err(TrySendError::Full(_)) => bail!(
                            "the output is too slow, recording stopped to avoid gaps in it"
                        ),
                        // `finish_recording` reports the write error.
                        Err(TrySendError::Closed(_)) => break Ok(()),
                    }
                }
                if let Some(player) = &mut outputs.player
                    && !player.input.send(&pkt.data)
                {
                    info!("player closed");
                    break Ok(());
                }
            }
            Some(n) = notifications.recv() => {
                info!("camera notification {} ({} bytes)", n.code, n.body.len());
            }
            _ = report.tick() => stats.log(started.elapsed()),
            _ = async { tokio::time::sleep_until(deadline.unwrap()).await }, if deadline.is_some() => {
                info!("duration reached");
                break Ok(());
            }
            _ = &mut interrupted => {
                info!("interrupted");
                break Ok(());
            }
        }
    };

    stats.log(started.elapsed());
    result
}

/// Joins the hotspot `ssid`, or the strongest camera hotspot if it is `None`.
/// Blocks until the connection is ready.
fn join_camera(ssid: Option<String>, password: Option<&str>) -> Result<()> {
    let ssid = match ssid {
        Some(ssid) => ssid,
        None => {
            info!("scanning for Insta360 hotspots ...");
            let strongest = wifi::find_cameras()?.into_iter().next();
            strongest
                .context(
                    "no camera hotspot found – enable Wi-Fi on the camera \
                     (SSID like 'X5 XXXXXX.OSC') or pass the SSID explicitly",
                )?
                .ssid
        }
    };
    match wifi_join::join(&ssid, password) {
        Err(wifi_join::Error::PasswordRequired) => {
            bail!("'{ssid}' needs the hotspot password: set INSTA360_WIFI_PASSWORD")
        }
        result => result.with_context(|| format!("cannot join '{ssid}'")),
    }
}

fn spawn_ffplay(codec: video::Codec) -> Result<Child> {
    Command::new("ffplay")
        .args([
            "-loglevel",
            "warning",
            "-fflags",
            "nobuffer",
            "-flags",
            "low_delay",
        ])
        // Close at the end of the video, and keep the status line out of our log.
        .args(["-autoexit", "-nostats"])
        .args(["-framedrop", "-window_title", "Insta360 X5"])
        // Show each picture at once instead of on a schedule. Otherwise ffplay
        // continues after a pause where it stopped and stays behind for good.
        .args(["-vf", "setpts=0"])
        .args(["-f", codec.ffmpeg_format(), "-i", "pipe:0"])
        .stdin(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("failed to start ffplay (is ffmpeg installed?)")
}

#[derive(Default)]
struct Stats {
    subtypes: std::collections::BTreeMap<u8, u64>,
    video_bytes: u64,
}

impl Stats {
    fn log(&self, elapsed: Duration) {
        let secs = elapsed.as_secs_f64().max(0.001);
        let types: Vec<String> = self
            .subtypes
            .iter()
            .map(|(t, n)| format!("0x{t:02x}:{n}"))
            .collect();
        info!(
            "{:.0}s: video {:.1} MB ({:.2} Mbit/s), packets by subtype [{}]",
            secs,
            self.video_bytes as f64 / 1e6,
            self.video_bytes as f64 * 8.0 / 1e6 / secs,
            types.join(" ")
        );
    }
}

/// Tests against the simulated camera in `tests/common/`.
#[cfg(test)]
mod tests {
    use super::*;
    use common::{Behavior, FakeCamera};
    use insta360_stream::protocol::{cmd, code};

    async fn run_with_output(fake: &FakeCamera, output: &str) -> Result<()> {
        // The duration only protects the tests from running forever.
        run_with_duration(fake, output, "5").await
    }

    async fn run_with_duration(fake: &FakeCamera, output: &str, seconds: &str) -> Result<()> {
        let addr = fake.addr.to_string();
        run(Args::parse_from([
            "live_view",
            "--addr",
            &addr,
            "--duration",
            seconds,
            "-o",
            output,
        ]))
        .await
    }

    #[tokio::test]
    async fn invalid_output_fails_before_the_stream_starts() {
        let mut fake = common::spawn(Behavior::default()).await;

        let error = run_with_output(&fake, "/missing/dir/x.h264")
            .await
            .unwrap_err();

        assert!(error.to_string().contains("/missing/dir/x.h264"));
        while let Ok(command) = fake.commands.try_recv() {
            assert_ne!(command.code, cmd::START_LIVE_STREAM);
        }
    }

    #[cfg(target_os = "linux")] // writing to /dev/full always fails
    #[tokio::test]
    async fn stream_is_stopped_if_writing_fails() {
        let mut fake = common::spawn(Behavior::default()).await;

        let error = run_with_output(&fake, "/dev/full").await.unwrap_err();

        let error = error.downcast_ref::<std::io::Error>().expect("I/O error");
        assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
        fake.expect_command(cmd::STOP_LIVE_STREAM).await;
    }

    /// A file with an old recording, deleted at the end of the test.
    struct OldRecording(PathBuf);

    impl OldRecording {
        fn create(name: &str) -> Self {
            let name = format!("live_view-{}-{name}.h264", std::process::id());
            let path = std::env::temp_dir().join(name);
            std::fs::write(&path, [0xaa; 1000]).unwrap();
            Self(path)
        }
    }

    impl Drop for OldRecording {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[tokio::test]
    async fn old_recording_is_kept_if_the_start_is_rejected() {
        let fake = common::spawn(Behavior {
            start_code: code::ERROR,
            ..Default::default()
        })
        .await;
        let old = OldRecording::create("rejected");

        run_with_output(&fake, old.0.to_str().unwrap())
            .await
            .unwrap_err();

        assert_eq!(std::fs::read(&old.0).unwrap(), [0xaa; 1000]);
    }

    #[tokio::test]
    async fn new_recording_replaces_a_longer_old_one() {
        let fake = common::spawn(Behavior {
            video_packets: 2,
            ..Default::default()
        })
        .await;
        let old = OldRecording::create("replaced");

        run_with_output(&fake, old.0.to_str().unwrap())
            .await
            .unwrap();

        let expected = [common::VIDEO_SPS, common::VIDEO_P].concat();
        assert_eq!(std::fs::read(&old.0).unwrap(), expected);
    }

    #[tokio::test]
    async fn lost_connection_is_an_error_after_saving_the_recording() {
        let fake = common::spawn(Behavior {
            video_packets: 2,
            close_after_video: true,
            ..Default::default()
        })
        .await;
        let file = OldRecording::create("lost");

        let error = run_with_output(&fake, file.0.to_str().unwrap())
            .await
            .unwrap_err();

        assert!(error.to_string().contains("connection"), "{error}");
        let expected = [common::VIDEO_SPS, common::VIDEO_P].concat();
        assert_eq!(std::fs::read(&file.0).unwrap(), expected);
    }

    #[tokio::test]
    async fn camera_that_is_silent_at_the_end_is_an_error() {
        let fake = common::spawn(Behavior {
            video_packets: 2,
            silent_after_video: true,
            ..Default::default()
        })
        .await;
        let file = OldRecording::create("silent");

        // The duration ends before the library notices the lost connection.
        let error = run_with_duration(&fake, file.0.to_str().unwrap(), "1")
            .await
            .unwrap_err();

        assert!(error.to_string().contains("may be missing"), "{error}");
        let expected = [common::VIDEO_SPS, common::VIDEO_P].concat();
        assert_eq!(std::fs::read(&file.0).unwrap(), expected);
    }

    #[test]
    fn first_error_is_returned() {
        assert!(first_error([Ok(()), Ok(()), Ok(())]).is_ok());
        let error = first_error([Ok(()), Err(anyhow!("a")), Err(anyhow!("b"))]).unwrap_err();
        assert_eq!(error.to_string(), "a");
    }

    /// Runs [`receive`] with a stream of `packets` that then stays open.
    async fn receive_packets(outputs: &mut Outputs, packets: usize) -> Result<()> {
        let args = Args::parse_from(["live_view", "--duration", "1"]);
        let (sender, mut stream) = mpsc::channel(packets);
        for _ in 0..packets {
            sender
                .try_send(StreamPacket {
                    subtype: STREAM_VIDEO,
                    header: [0; 9],
                    data: Bytes::from_static(common::VIDEO_SPS),
                })
                .unwrap();
        }
        let (_notify, mut notifications) = mpsc::channel(1);
        let limit = Duration::from_secs(10);
        tokio::time::timeout(
            limit,
            receive(&args, &mut stream, &mut notifications, outputs),
        )
        .await
        .expect("receive hangs")
    }

    /// An output that accepts one byte and then nothing more. It stays open as
    /// long as the second value exists.
    fn stalled() -> (tokio::io::DuplexStream, tokio::io::DuplexStream) {
        tokio::io::duplex(1)
    }

    #[tokio::test]
    async fn duration_ends_a_stalled_recording() {
        let (output, _reader) = stalled();
        let mut outputs = Outputs {
            recording: Some(Writer::spawn(output, RECORDING_QUEUE)),
            player: None,
        };

        receive_packets(&mut outputs, 100).await.unwrap();

        let error = finish_recording(outputs.recording.unwrap())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("missing"), "{error}");
    }

    #[tokio::test]
    async fn recording_stops_with_an_error_instead_of_gaps() {
        let (output, _reader) = stalled();
        let mut outputs = Outputs {
            recording: Some(Writer::spawn(output, RECORDING_QUEUE)),
            player: None,
        };

        let error = receive_packets(&mut outputs, RECORDING_QUEUE + 10)
            .await
            .unwrap_err();

        assert!(error.to_string().contains("too slow"), "{error}");
    }

    #[tokio::test]
    async fn player_continues_at_the_next_parameter_sets() {
        use tokio::io::AsyncReadExt;
        const SPS: Bytes = Bytes::from_static(common::VIDEO_SPS);
        const P: Bytes = Bytes::from_static(common::VIDEO_P);
        let (output, mut reader) = tokio::io::duplex(1);
        let mut input = PlayerInput::new(output);

        // Nothing is read yet, so the queue fills up.
        while !input.dropping {
            assert!(input.send(&P));
        }
        // One write in progress at most, the rest waits in the queue.
        let mut queued = vec![0; PLAYER_QUEUE * P.len()];
        reader.read_exact(&mut queued).await.unwrap();

        assert!(input.send(&P));
        assert!(input.dropping, "must wait for parameter sets");
        assert!(input.send(&SPS));
        assert!(input.send(&P));
        assert!(!input.dropping);

        let reading = async {
            let mut rest = Vec::new();
            reader.read_to_end(&mut rest).await.unwrap();
            rest
        };
        let (rest, finished) = tokio::join!(reading, input.writer.finish());
        finished.unwrap().unwrap();
        assert_eq!(rest, [SPS, P].concat());
    }

    #[tokio::test]
    async fn closed_player_is_noticed_while_dropping() {
        let (output, reader) = stalled();
        let mut input = PlayerInput::new(output);
        while !input.dropping {
            assert!(input.send(&Bytes::from_static(common::VIDEO_P)));
        }

        drop(reader);
        while !input.writer.task.is_finished() {
            tokio::task::yield_now().await;
        }

        assert!(!input.send(&Bytes::from_static(common::VIDEO_P)));
    }

    /// Sends `packets` to an output that accepts `step` bytes at a time with
    /// pauses shorter than [`FINISH_LIMIT`]. Everything must arrive.
    async fn check_slow_output(packets: &[Bytes], step: usize) {
        use tokio::io::AsyncReadExt;
        let (output, mut reader) = tokio::io::duplex(1);
        let writer = Writer::spawn(output, RECORDING_QUEUE);
        for packet in packets {
            writer.send(packet).unwrap();
        }

        let reading = async {
            let mut received = 0;
            let mut buffer = vec![0; step];
            while reader.read_exact(&mut buffer).await.is_ok() {
                received += buffer.len();
                tokio::time::sleep(FINISH_LIMIT / 3).await;
            }
            received
        };
        let (received, finished) = tokio::join!(reading, writer.finish());

        finished.expect("gave up").unwrap();
        assert_eq!(received, packets.iter().map(Bytes::len).sum::<usize>());
    }

    #[tokio::test]
    async fn slow_output_gets_everything() {
        check_slow_output(&vec![Bytes::from_static(&[1; 10]); 4], 10).await;
    }

    #[tokio::test]
    async fn slow_output_gets_a_large_picture() {
        // Takes more than twice FINISH_LIMIT for this one packet.
        check_slow_output(&[vec![1; 8 * WRITE_CHUNK].into()], WRITE_CHUNK).await;
    }

    /// Starts `program` in place of ffplay and measures how long
    /// [`Player::finish`] takes.
    #[cfg(unix)]
    async fn finish_player(program: &str, args: &[&str]) -> Duration {
        let mut process = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let input = PlayerInput::new(process.stdin.take().unwrap());
        let started = Instant::now();
        tokio::time::timeout(Duration::from_secs(10), Player { process, input }.finish())
            .await
            .expect("finish hangs");
        started.elapsed()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn player_that_stays_open_is_closed() {
        // Like a paused ffplay: does not react to the end of its input.
        assert!(finish_player("sleep", &["60"]).await >= FINISH_LIMIT);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn player_that_ends_by_itself_is_not_waited_for() {
        assert!(finish_player("cat", &[]).await < FINISH_LIMIT);
    }
}
