//! Tests of the nmcli helpers that do not need NetworkManager.

use insta360_stream::wifi::{display_args, looks_like_camera, split_terse};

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

#[test]
fn display_args_hides_the_password() {
    assert_eq!(
        display_args(&[
            "device", "wifi", "connect", "X5 A.OSC", "password", "secret"
        ]),
        "device wifi connect X5 A.OSC password ***"
    );
}

#[test]
fn display_args_hides_the_password_if_the_ssid_is_password() {
    assert_eq!(
        display_args(&[
            "device", "wifi", "connect", "password", "password", "secret"
        ]),
        "device wifi connect password *** ***"
    );
}

#[test]
fn display_args_keeps_other_arguments() {
    assert_eq!(
        display_args(&["device", "wifi", "rescan"]),
        "device wifi rescan"
    );
    assert_eq!(display_args(&[]), "");
}
