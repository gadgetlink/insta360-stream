//! Tests of the Wi-Fi helpers that do not need NetworkManager.

use insta360_stream::wifi::looks_like_camera;

#[test]
fn camera_names() {
    assert!(looks_like_camera("X5 EXAMPLE.OSC"));
    assert!(looks_like_camera("Insta360 X5"));
    assert!(!looks_like_camera("SomeOtherNetwork"));
}
