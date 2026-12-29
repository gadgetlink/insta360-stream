//! Tests of the hand-written protobuf encoding.

use insta360_stream::messages::{PbWriter, StartLiveStream, VideoResolution};

#[test]
fn varint_encoding() {
    let mut w = PbWriter::new();
    w.uint(1, 300);
    assert_eq!(w.finish(), vec![0x08, 0xac, 0x02]);
}

#[test]
fn default_values_are_omitted() {
    let mut w = PbWriter::new();
    w.uint(1, 0).bool(2, false);
    assert!(w.finish().is_empty());
}

#[test]
fn bytes_field() {
    let mut w = PbWriter::new();
    w.bytes(3, b"ab");
    assert_eq!(w.finish(), vec![0x1a, 2, b'a', b'b']);
}

#[test]
fn start_live_stream_default() {
    // enableVideo=1, videoBitrate=40, resolution=2 (1920x960),
    // videoBitrate1=40, resolution1=34 (424x240), previewStreamNum=1
    assert_eq!(
        StartLiveStream::default().encode(),
        vec![0x10, 0x01, 0x30, 40, 0x38, 2, 0x48, 40, 0x50, 34, 0x58, 1]
    );
}

#[test]
fn resolution_from_str() {
    assert_eq!("1440x720".parse(), Ok(VideoResolution::Res1440x720P30));
    let err = "123x45".parse::<VideoResolution>().unwrap_err();
    assert!(
        err.contains("1920x960"),
        "error should list valid values: {err}"
    );
}
