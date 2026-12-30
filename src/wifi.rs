//! Finding the camera's Wi-Fi hotspot.
//!
//! The X5 serves its preview only to clients associated with its own
//! hotspot, so the computer has to join that network before
//! [`crate::client::Camera::connect`] can work.
//!
//! - The hotspot must be enabled on the camera first.
//! - Its SSID looks like `X5 XXXXXX.OSC`.
//! - The password is individual per camera and shown in the camera's Wi-Fi
//!   settings.
//!
//! This module only knows how to recognise a camera. Joining, leaving and
//! forgetting networks is done by the crate [`wifi_join`], which is
//! re-exported here. It works on Linux with NetworkManager. On other systems,
//! join the hotspot manually and skip this module.
//!
//! ```no_run
//! use insta360_stream::wifi::{self, wifi_join};
//!
//! // Strongest signal first.
//! if let Some(camera) = wifi::find_cameras()?.first() {
//!     // A camera that was joined before needs no password.
//!     let password = if camera.known { None } else { Some("the password") };
//!     wifi_join::join(&camera.ssid, password)?;
//! }
//! # Ok::<(), wifi_join::Error>(())
//! ```
//!
//! The functions here and in [`wifi_join`] are *blocking* (a scan takes
//! several seconds). In async code, call them through
//! `tokio::task::spawn_blocking` so that they do not stall other tasks.
//!
//! While connected to the camera's hotspot, the computer has no internet
//! access through Wi-Fi.

pub use wifi_join;
use wifi_join::Network;

/// Guesses from the network name (SSID) whether it is an Insta360 camera
/// hotspot.
///
/// True if the SSID ends with `.OSC` (Insta360 X models, e.g.
/// `X5 EXAMPLE.OSC`) or contains "insta360" in any capitalisation. This is a
/// heuristic: other devices could use similar names.
pub fn looks_like_camera(ssid: &str) -> bool {
    ssid.ends_with(".OSC") || ssid.to_ascii_lowercase().contains("insta360")
}

/// Scans for Wi-Fi networks and returns those that look like Insta360 cameras
/// (see [`looks_like_camera`]), strongest signal first. Each SSID appears only
/// once.
///
/// Takes a little over 3 seconds. Returns an empty list if no camera is in
/// range. A hotspot that was switched on just now can be missing; scan again
/// in that case.
pub fn find_cameras() -> wifi_join::Result<Vec<Network>> {
    Ok(only_cameras(wifi_join::scan()?, |network| &network.ssid))
}

/// Keeps the networks that look like cameras, in the same order.
///
/// Generic, because tests cannot create a [`Network`] themselves.
fn only_cameras<T>(mut networks: Vec<T>, ssid: impl Fn(&T) -> &str) -> Vec<T> {
    networks.retain(|network| looks_like_camera(ssid(network)));
    networks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_cameras_keeps_cameras_in_order() {
        let networks = vec!["X5 NEAR.OSC", "Neighbour", "X5 FAR.OSC"];
        assert_eq!(
            only_cameras(networks, |ssid| ssid),
            ["X5 NEAR.OSC", "X5 FAR.OSC"]
        );
        assert!(only_cameras(vec!["Neighbour"], |ssid| ssid).is_empty());
    }
}
