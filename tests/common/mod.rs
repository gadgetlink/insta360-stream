//! A fake Insta360 camera for tests: a TCP server on 127.0.0.1 that speaks
//! enough of the port-6666 protocol to exercise [`insta360_stream::client`].
//!
//! Files in `tests/common/` are not compiled as test crates of their own;
//! test files include them with `mod common;`.

#![allow(dead_code)] // not every test file uses every helper

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use insta360_stream::protocol::{InstaCodec, Packet, STREAM_VIDEO, cmd, code};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::mpsc;
use tokio_util::codec::FramedRead;

/// Stream subtype the fake uses for non-video data (like gyro on the X5).
pub const STREAM_OTHER: u8 = 0x10;

/// H.264 SPS + PPS, the start of every video stream.
pub const VIDEO_SPS: &[u8] = &[0, 0, 0, 1, 0x67, 0x64, 0, 0, 0, 1, 0x68, 0xee];
/// An H.264 P slice.
pub const VIDEO_P: &[u8] = &[0, 0, 0, 1, 0x41, 0x9a];

/// How the fake camera behaves.
#[derive(Debug, Clone)]
pub struct Behavior {
    /// Answer the sync handshake.
    pub reply_sync: bool,
    /// Response code for START_LIVE_STREAM.
    pub start_code: u16,
    /// Send a notification with this code, using the seq of
    /// START_LIVE_STREAM, before the response to that command.
    pub notify_before_start_reply: Option<u16>,
    /// Number of video packets sent after START_LIVE_STREAM
    /// (each followed by one non-video packet).
    pub video_packets: usize,
    /// Close the connection after the video packets.
    pub close_after_video: bool,
    /// Keep the connection open after the start and the video packets, but
    /// never answer again, like a camera that is out of range.
    pub silent_after_start: bool,
}

impl Default for Behavior {
    fn default() -> Self {
        Self {
            reply_sync: true,
            start_code: code::OK,
            notify_before_start_reply: None,
            video_packets: 10,
            close_after_video: false,
            silent_after_start: false,
        }
    }
}

/// A command the fake camera received from the client.
#[derive(Debug, Clone)]
pub struct ReceivedCommand {
    pub code: u16,
    pub seq: u32,
    pub body: Bytes,
}

pub struct FakeCamera {
    /// Address to pass to `Camera::connect`.
    pub addr: SocketAddr,
    /// Every command the client sent, in order.
    pub commands: mpsc::UnboundedReceiver<ReceivedCommand>,
}

impl FakeCamera {
    /// Waits for the next command with the given code, skipping others.
    pub async fn expect_command(&mut self, wanted: u16) -> ReceivedCommand {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let c = self.commands.recv().await.expect("fake camera stopped");
                if c.code == wanted {
                    return c;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for command {wanted}"))
    }
}

/// Builds a complete frame: length prefix + `body`.
pub fn frame(body: &[u8]) -> Vec<u8> {
    let mut f = ((body.len() + 4) as u32).to_le_bytes().to_vec();
    f.extend_from_slice(body);
    f
}

fn response(code: u16, seq: u32) -> Vec<u8> {
    let mut b = vec![4, 0, 0];
    b.extend_from_slice(&code.to_le_bytes());
    b.push(2);
    b.extend_from_slice(&seq.to_le_bytes()[..3]);
    b.extend_from_slice(&[0x80, 0, 0]);
    frame(&b)
}

fn stream(subtype: u8, payload: &[u8]) -> Vec<u8> {
    let mut b = vec![1, 0, 0, subtype, 0, 0, 0, 0, 0, 0, 0, 0];
    b.extend_from_slice(payload);
    frame(&b)
}

async fn send_video(w: &mut OwnedWriteHalf, n: usize) -> std::io::Result<()> {
    for i in 0..n {
        let nal = if i == 0 { VIDEO_SPS } else { VIDEO_P };
        w.write_all(&stream(STREAM_VIDEO, nal)).await?;
        w.write_all(&stream(STREAM_OTHER, b"gyro")).await?;
    }
    Ok(())
}

/// Starts a fake camera that accepts one connection.
pub async fn spawn(behavior: Behavior) -> FakeCamera {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, commands) = mpsc::unbounded_channel();

    tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let (r, mut w) = sock.into_split();
        // The codec decodes client commands as `Packet::Response`, since
        // command and response share the same layout.
        let mut reader = FramedRead::new(r, InstaCodec);

        while let Some(Ok(pkt)) = reader.next().await {
            let result = match pkt {
                Packet::Sync if behavior.reply_sync => {
                    w.write_all(&frame(b"\x06\x00\x00syNceNdinS")).await
                }
                Packet::Keepalive => w.write_all(&frame(&[5, 0, 0])).await,
                Packet::Response { code: c, seq, body } => {
                    let _ = tx.send(ReceivedCommand { code: c, seq, body });
                    if c == cmd::START_LIVE_STREAM {
                        if let Some(n) = behavior.notify_before_start_reply
                            && w.write_all(&response(n, seq)).await.is_err()
                        {
                            return;
                        }
                        let mut r = w.write_all(&response(behavior.start_code, seq)).await;
                        if r.is_ok() && behavior.start_code == code::OK {
                            r = send_video(&mut w, behavior.video_packets).await;
                            if behavior.close_after_video {
                                return;
                            }
                        }
                        if behavior.silent_after_start {
                            std::future::pending::<()>().await;
                        }
                        r
                    } else {
                        w.write_all(&response(code::OK, seq)).await
                    }
                }
                _ => Ok(()),
            };
            if result.is_err() {
                return;
            }
        }
    });

    FakeCamera { addr, commands }
}
