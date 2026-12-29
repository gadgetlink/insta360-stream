//! Tests of the nmcli helpers that do not need NetworkManager.

use insta360_stream::wifi::{looks_like_camera, split_terse};

#[test]
fn terse_split_handles_escaped_colons() {
    assert_eq!(
        split_terse(r"70:X5 EXAM\:PLE.OSC"),
        vec!["70", "X5 EXAM:PLE.OSC"]
    );
}

#[test]
fn terse_split_empty_fields() {
    assert_eq!(split_terse("yes:"), vec!["yes", ""]);
}

#[test]
fn camera_names() {
    assert!(looks_like_camera("X5 EXAMPLE.OSC"));
    assert!(looks_like_camera("Insta360 X5"));
    assert!(!looks_like_camera("SomeOtherNetwork"));
}
