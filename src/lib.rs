//! Wireless live preview from an Insta360 X5.
//!
//! See the README for an overview, the data flow and the protocol. Start
//! reading the API at [`client::Camera`].
//!
//! The camera opens a Wi-Fi hotspot (`X5 XXXXXX.OSC`, camera at
//! `192.168.42.1`). Over TCP port 6666 it speaks an undocumented,
//! length-prefixed protocol with protobuf command bodies; after
//! `START_LIVE_STREAM` the dual-fisheye preview arrives as Annex-B video on
//! the same socket.
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! use insta360_stream::{client::{Camera, Config}, messages::StartLiveStream, protocol};
//!
//! let (cam, mut stream, _notifications) =
//!     Camera::connect(protocol::DEFAULT_ADDR, Config::default()).await?;
//! cam.start_live_stream(Some(&StartLiveStream::default())).await?;
//! while let Some(pkt) = stream.recv().await {
//!     if pkt.subtype == protocol::STREAM_VIDEO {
//!         // pkt.data: H.264 Annex-B
//!     }
//! }
//! # Ok(()) }
//! ```

pub mod client;
pub mod messages;
pub mod protocol;
pub mod video;
pub mod wifi;
