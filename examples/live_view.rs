//! Example / test tool: live preview from an Insta360 X5.
//!
//! Shows how to use the `insta360_stream` library. Run with
//! `cargo run --example live_view -- --help`.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Parser;
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, Stdout};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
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

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    run(Args::parse()).await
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
    let mut outputs = Outputs::open(args.output.as_deref()).await?;

    let params = StartLiveStream {
        resolution: args.resolution,
        video_bitrate: args.bitrate,
        ..Default::default()
    };
    cam.start_live_stream((!args.empty_start).then_some(&params))
        .await?;

    // Stop the stream in any case, also after an error.
    let result = receive(&args, &mut stream, &mut notifications, &mut outputs).await;
    if let Err(e) = cam.stop_live_stream().await {
        warn!("stopping live stream failed: {e}");
    }
    result?;

    if let Some(mut f) = outputs.file {
        f.flush().await?;
    }
    if let Some(mut out) = outputs.stdout {
        out.flush().await?;
    }
    if let Some(mut p) = outputs.player {
        drop(p.stdin.take());
        let _ = p.wait().await;
    }
    Ok(())
}

/// Where the video goes.
struct Outputs {
    file: Option<File>,
    stdout: Option<Stdout>,
    /// Started by [`receive`] as soon as the codec is known.
    player: Option<Child>,
}

impl Outputs {
    /// Opens the output file, or stdout for "-". An existing file keeps its
    /// content until [`receive`] empties it: if the stream cannot be started,
    /// an old recording is not lost.
    async fn open(output: Option<&Path>) -> Result<Self> {
        let mut outputs = Self {
            file: None,
            stdout: None,
            player: None,
        };
        match output {
            None => {}
            Some(path) if path.as_os_str() == "-" => outputs.stdout = Some(tokio::io::stdout()),
            Some(path) => {
                let file = File::options()
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(path)
                    .await
                    .with_context(|| format!("create {}", path.display()))?;
                outputs.file = Some(file);
            }
        }
        Ok(outputs)
    }
}

/// Removes the old content of a regular file. Pipes and devices have none.
async fn empty_file(file: &File) -> std::io::Result<()> {
    if file.metadata().await?.is_file() {
        file.set_len(0).await?;
    }
    Ok(())
}

/// Passes the running stream on to the outputs until the duration is reached,
/// the user interrupts, the player is closed or the connection is lost. Does
/// not stop the stream.
async fn receive(
    args: &Args,
    stream: &mut mpsc::Receiver<StreamPacket>,
    notifications: &mut mpsc::Receiver<Response>,
    outputs: &mut Outputs,
) -> Result<()> {
    if let Some(f) = &outputs.file {
        empty_file(f).await.context("empty the output file")?;
    }
    let mut codec: Option<video::Codec> = None;

    let started = Instant::now();
    let deadline = args
        .duration
        .map(|s| tokio::time::Instant::now() + Duration::from_secs(s));
    let mut stats = Stats::default();
    let mut report = tokio::time::interval(Duration::from_secs(5));
    report.tick().await;

    loop {
        tokio::select! {
            pkt = stream.recv() => {
                let Some(pkt) = pkt else {
                    warn!("connection lost");
                    break;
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
                                outputs.player = Some(spawn_ffplay(c)?);
                            }
                        }
                        None => continue,
                    }
                }

                if let Some(f) = outputs.file.as_mut() {
                    f.write_all(&pkt.data).await?;
                }
                if let Some(out) = outputs.stdout.as_mut() {
                    out.write_all(&pkt.data).await?;
                }
                if let Some(p) = outputs.player.as_mut() {
                    let stdin = p.stdin.as_mut().expect("piped stdin");
                    if stdin.write_all(&pkt.data).await.is_err() {
                        info!("player closed");
                        break;
                    }
                }
            }
            Some(n) = notifications.recv() => {
                info!("camera notification {} ({} bytes)", n.code, n.body.len());
            }
            _ = report.tick() => stats.log(started.elapsed()),
            _ = async { tokio::time::sleep_until(deadline.unwrap()).await }, if deadline.is_some() => {
                info!("duration reached");
                break;
            }
            _ = tokio::signal::ctrl_c() => {
                info!("interrupted");
                break;
            }
        }
    }

    stats.log(started.elapsed());
    Ok(())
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
        .args(["-framedrop", "-window_title", "Insta360 X5"])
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
        let addr = fake.addr.to_string();
        // The duration only protects the tests from running forever.
        run(Args::parse_from([
            "live_view",
            "--addr",
            &addr,
            "--duration",
            "5",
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
            close_after_video: true,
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
}
