//! Byte-exact tests of the port-6666 frame format.

use bytes::{BufMut, Bytes, BytesMut};
use insta360_stream::protocol::{CodecError, InstaCodec, Packet, STREAM_VIDEO, cmd};
use tokio_util::codec::{Decoder, Encoder};

fn encode(p: Packet) -> BytesMut {
    let mut b = BytesMut::new();
    InstaCodec.encode(p, &mut b).unwrap();
    b
}

#[test]
fn sync_bytes() {
    assert_eq!(
        &encode(Packet::Sync)[..],
        b"\x11\x00\x00\x00\x06\x00\x00syNceNdinS"
    );
}

#[test]
fn keepalive_bytes() {
    assert_eq!(
        &encode(Packet::Keepalive)[..],
        b"\x07\x00\x00\x00\x05\x00\x00"
    );
}

#[test]
fn command_bytes() {
    let b = encode(Packet::command(
        cmd::START_LIVE_STREAM,
        0x0203,
        vec![0x10, 0x01],
    ));
    assert_eq!(
        &b[..],
        &[
            18, 0, 0, 0, 4, 0, 0, 1, 0, 2, 3, 2, 0, 0x80, 0, 0, 0x10, 0x01
        ]
    );
}

#[test]
fn command_seq_is_truncated_to_24_bit() {
    let b = encode(Packet::command(1, 0x0102_0304, Vec::new()));
    assert_eq!(&b[10..13], &[0x04, 0x03, 0x02]);
}

#[test]
fn decode_response_and_stream() {
    let mut buf = BytesMut::new();
    // response: OK, seq 5, body [0xaa]
    buf.put_slice(&[17, 0, 0, 0, 4, 0, 0, 200, 0, 2, 5, 0, 0, 0x80, 0, 0, 0xaa]);
    // stream: subtype 0x20, payload 00 00 00 01 67
    buf.put_slice(&[
        21, 0, 0, 0, 1, 0, 0, 0x20, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 1, 0x67,
    ]);
    // first half of a keepalive
    buf.put_slice(&[7, 0, 0]);

    let mut c = InstaCodec;
    assert_eq!(
        c.decode(&mut buf).unwrap(),
        Some(Packet::Response {
            code: 200,
            seq: 5,
            body: Bytes::from_static(&[0xaa])
        })
    );
    match c.decode(&mut buf).unwrap() {
        Some(Packet::Stream { subtype, data, .. }) => {
            assert_eq!(subtype, STREAM_VIDEO);
            assert_eq!(&data[..], &[0, 0, 0, 1, 0x67]);
        }
        other => panic!("expected stream packet, got {other:?}"),
    }
    // incomplete frame: wait for more data
    assert_eq!(c.decode(&mut buf).unwrap(), None);
    buf.put_slice(&[0, 5, 0, 0]);
    assert_eq!(c.decode(&mut buf).unwrap(), Some(Packet::Keepalive));
    assert!(buf.is_empty());
}

#[test]
fn encode_decode_roundtrip_sync() {
    let mut b = encode(Packet::Sync);
    assert_eq!(InstaCodec.decode(&mut b).unwrap(), Some(Packet::Sync));
}

#[test]
fn unknown_type_is_preserved() {
    let mut b = BytesMut::from(&[8, 0, 0, 0, 0x09, 0, 0, 0x42][..]);
    assert_eq!(
        InstaCodec.decode(&mut b).unwrap(),
        Some(Packet::Unknown {
            kind: 0x09,
            body: Bytes::from_static(&[0x09, 0, 0, 0x42])
        })
    );
}

#[test]
fn absurd_length_is_an_error() {
    let mut b = BytesMut::from(&[0xff, 0xff, 0xff, 0x7f, 1, 0, 0][..]);
    assert!(matches!(
        InstaCodec.decode(&mut b),
        Err(CodecError::BadLength(_))
    ));

    let mut b = BytesMut::from(&[2, 0, 0, 0][..]);
    assert!(matches!(
        InstaCodec.decode(&mut b),
        Err(CodecError::BadLength(2))
    ));
}
