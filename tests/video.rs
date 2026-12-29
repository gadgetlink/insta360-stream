//! Tests of the Annex-B codec detection.

use insta360_stream::video::{Codec, detect_codec};

#[test]
fn detects_h264() {
    assert_eq!(
        detect_codec(&[0, 0, 0, 1, 0x67, 0x64, 0, 0, 1, 0x68]),
        Some(Codec::H264)
    );
}

#[test]
fn detects_h265() {
    assert_eq!(
        detect_codec(&[0, 0, 0, 1, 0x40, 0x01, 0, 0, 1, 0x42, 1]),
        Some(Codec::H265)
    );
}

#[test]
fn h264_p_slice_is_not_mistaken_for_h265_vps() {
    // 0x41 = H.264 P slice, but (0x41 >> 1) == 32 == H.265 VPS type
    assert_eq!(detect_codec(&[0, 0, 1, 0x41, 0x9a]), None);
    // Slices starting at macroblock 127 to 254 continue with 0x01, like a VPS
    assert_eq!(detect_codec(&[0, 0, 0, 1, 0x41, 0x01, 0xe2, 0x20]), None);
}

#[test]
fn detects_h265_sps_without_vps() {
    assert_eq!(
        detect_codec(&[0, 0, 0, 1, 0x42, 0x01, 0x01]),
        Some(Codec::H265)
    );
}

#[test]
fn sps_after_other_nal_units() {
    assert_eq!(
        detect_codec(&[0, 0, 1, 0x09, 0xf0, 0, 0, 0, 1, 0x67, 0x64]),
        Some(Codec::H264)
    );
}

#[test]
fn empty_and_garbage() {
    assert_eq!(detect_codec(&[]), None);
    assert_eq!(detect_codec(&[1, 2, 3, 4, 5, 6]), None);
}
