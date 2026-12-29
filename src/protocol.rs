//! Wire format of the Insta360 TCP control/preview channel (port 6666).
//!
//! This module only deals with *bytes ⇄ frames*. It knows nothing about
//! sockets, timing or what the camera expects next; that is the job of
//! [`crate::client`].
//!
//! # Frame layout
//!
//! TCP delivers one continuous byte stream. The camera protocol divides that
//! stream into *frames*. Every frame starts with its own length, so a reader
//! always knows where the current frame ends and the next one begins:
//!
//! ```text
//! [u32 little-endian length, counts itself][3 byte type][rest of the frame ...]
//! ```
//!
//! Example: a keepalive is `07 00 00 00 05 00 00`, i.e. length 7 (4 length
//! bytes + 3 type bytes), type `05 00 00`, nothing else.
//!
//! Known types:
//!
//! | type       | meaning                                                   |
//! |------------|-----------------------------------------------------------|
//! | `01 00 00` | stream data (video / gyro / ...), 12 byte header in total  |
//! | `04 00 00` | command (client → camera) or response/notification        |
//! | `05 00 00` | keepalive, empty                                           |
//! | `06 00 00` | sync, followed by the ASCII magic `syNceNdinS`             |
//!
//! Command/response and stream frames have a 12-byte header (counted from
//! the first type byte, *without* the 4 length bytes):
//!
//! ```text
//! command / response:
//!   byte  0..3   type 04 00 00
//!   byte  3..5   command code or response code (u16 little-endian)
//!   byte  5      always 0x02
//!   byte  6..9   sequence number (24 bit little-endian)
//!   byte  9..12  80 00 00 (meaning unknown)
//!   byte 12..    protobuf body
//!
//! stream:
//!   byte  0..3   type 01 00 00
//!   byte  3      sub type (0x20 = video on the X5)
//!   byte  4..12  timestamp / flags (only partially understood)
//!   byte 12..    payload (for video: H.264 Annex-B bytes)
//! ```
//!
//! The protocol is undocumented; this is based on community reverse
//! engineering (RigacciOrg/insta360-wifi-api, insta360-go-ultra-sdk,
//! Gallofok/insta360-x5-remote).

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

/// Default address of the camera on its own Wi-Fi hotspot.
///
/// The camera always has the IP `192.168.42.1` in its hotspot network; the
/// control/preview service listens on TCP port 6666.
pub const DEFAULT_ADDR: &str = "192.168.42.1:6666";

/// Magic that follows the three sync type bytes (`06 00 00`).
///
/// The client sends it right after connecting; the camera echoes the same
/// frame back. Only then does the session count as established.
pub const SYNC_MAGIC: &[u8; 10] = b"syNceNdinS";

/// Upper bound for a single frame (16 MiB).
///
/// Real frames are at most a few hundred KB. If the length field claims more,
/// the reader is no longer aligned with the frame boundaries (e.g. because of
/// a bug or corrupted data) and reads garbage as a length. Without this limit
/// it would then try to buffer gigabytes waiting for a frame that never ends.
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

/// Length of the header of command/response and stream frames, counted from
/// the type bytes, i.e. *without* the 4-byte length prefix.
/// See the module documentation for the byte layout.
pub const HEADER_LEN: usize = 12;

// First byte of the 3-byte frame type. The other two type bytes are always 0.
const TYPE_STREAM: u8 = 0x01;
const TYPE_MESSAGE: u8 = 0x04;
const TYPE_KEEPALIVE: u8 = 0x05;
const TYPE_SYNC: u8 = 0x06;

/// Command codes the phone app sends to the camera (bytes 3..5 of a command
/// frame). Only `START_LIVE_STREAM`, `STOP_LIVE_STREAM` and
/// `GET_CURRENT_CAPTURE_STATUS` are used by this library so far; the others
/// are listed for later use.
pub mod cmd {
    pub const START_LIVE_STREAM: u16 = 1;
    pub const STOP_LIVE_STREAM: u16 = 2;
    pub const TAKE_PICTURE: u16 = 3;
    pub const START_CAPTURE: u16 = 4;
    pub const STOP_CAPTURE: u16 = 5;
    pub const SET_OPTIONS: u16 = 7;
    pub const GET_OPTIONS: u16 = 8;
    pub const GET_FILE_LIST: u16 = 13;
    pub const GET_CURRENT_CAPTURE_STATUS: u16 = 15;
}

/// Codes in frames sent by the camera (bytes 3..5 of a response frame).
///
/// `OK` and `ERROR` answer a command (like HTTP status codes). Codes from
/// `0x2000` (8192) upwards are *notifications*: the camera sends them on its
/// own, e.g. when the storage changes, without a preceding command.
pub mod code {
    pub const OK: u16 = 200;
    pub const ERROR: u16 = 500;
    pub const NOTIFY_STORAGE_UPDATE: u16 = 8198;
    pub const NOTIFY_CAPTURE_STATUS: u16 = 8208;
}

/// Stream sub type carrying the H.264/H.265 preview video on the X5.
///
/// Stream frames with other sub types carry other data (e.g. gyroscope
/// readings) and must not be fed to a video decoder.
pub const STREAM_VIDEO: u8 = 0x20;

/// One decoded frame of the 6666 protocol.
///
/// This is the "parsed" form of a frame: the decoder ([`InstaCodec`]) turns
/// bytes from the socket into a `Packet`, the encoder turns a `Packet` into
/// bytes for the socket.
///
/// The `Bytes` fields do not own a copy of the data; they are views into the
/// receive buffer (see the [`bytes`] crate). Cloning a `Packet` is therefore
/// cheap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Packet {
    /// Sync handshake frame (`06 00 00 syNceNdinS`). Sent by the client once
    /// after connecting and echoed by the camera.
    Sync,
    /// Keepalive frame (`05 00 00`). Both sides send one every 2 seconds;
    /// a side that hears nothing for a while assumes the connection is dead.
    Keepalive,
    /// Client → camera command. Only ever *encoded*, never decoded (see
    /// [`InstaCodec`]).
    ///
    /// - `code`: what to do, one of the constants in [`cmd`]
    /// - `seq`: sequence number chosen by the client; the camera's response
    ///   carries the same number, which is how responses are matched to
    ///   commands. Only the lower 24 bits are transmitted.
    /// - `body`: protobuf-encoded parameters, often empty
    Command { code: u16, seq: u32, body: Bytes },
    /// Camera → client frame of type `04`: either the response to a command
    /// (same `seq` as the command, `code` like [`code::OK`]) or an
    /// unsolicited notification (`code` ≥ `0x2000`).
    ///
    /// `body` is the protobuf payload after the 12-byte header.
    Response { code: u16, seq: u32, body: Bytes },
    /// Stream data (type `01`).
    ///
    /// - `subtype`: what kind of data, [`STREAM_VIDEO`] for video
    /// - `header`: raw header bytes 3..12 of the frame. `header[0]` is the
    ///   sub type again; the remaining bytes contain a timestamp and flags
    ///   whose meaning is only partially known. Kept so that they can be
    ///   examined later.
    /// - `data`: the payload after the 12-byte header, for video a piece of
    ///   the H.264 Annex-B stream
    Stream {
        subtype: u8,
        header: [u8; 9],
        data: Bytes,
    },
    /// A frame whose type this library does not know (or one that is too
    /// short for its type). `kind` is the first type byte, `body` the whole
    /// frame without the length prefix. Kept instead of discarded so that it
    /// shows up in debug logs.
    Unknown { kind: u8, body: Bytes },
}

impl Packet {
    /// Convenience constructor for [`Packet::Command`].
    ///
    /// `body` accepts anything convertible into [`Bytes`], e.g. a `Vec<u8>`
    /// from [`crate::messages::StartLiveStream::encode`] or `Vec::new()` for
    /// an empty body.
    ///
    /// ```
    /// use insta360_stream::protocol::{Packet, cmd};
    /// let p = Packet::command(cmd::STOP_LIVE_STREAM, 7, Vec::new());
    /// ```
    pub fn command(code: u16, seq: u32, body: impl Into<Bytes>) -> Self {
        Packet::Command {
            code,
            seq,
            body: body.into(),
        }
    }

    /// Reads the timestamp from the `header` of a [`Packet::Stream`].
    ///
    /// Interprets `header[0..4]` as a u32 little-endian, which is how the
    /// GO Ultra project decodes it. **Unverified for the X5**: there,
    /// `header[0]` is the sub type, so the value is probably not a plain
    /// timestamp. Currently not used by the library.
    pub fn stream_timestamp(header: &[u8; 9]) -> u32 {
        u32::from_le_bytes([header[0], header[1], header[2], header[3]])
    }
}

/// Errors of the frame decoder/encoder.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// Reading from or writing to the socket failed (connection reset,
    /// network gone, ...). Also used for "this packet cannot be encoded".
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// The length field of a frame is impossible (below 7 or above
    /// [`MAX_FRAME_LEN`]). The byte stream is out of sync; the connection
    /// cannot be recovered and has to be closed.
    #[error("invalid frame length {0}")]
    BadLength(usize),
}

/// Codec that converts between the TCP byte stream and [`Packet`]s.
///
/// "Codec" here means the pair of [`Decoder`] (bytes → packets) and
/// [`Encoder`] (packets → bytes) from `tokio_util`. It is used together with
/// `tokio_util::codec::Framed`, which does the actual reading and writing:
///
/// - On **receive**, `Framed` reads whatever bytes the socket has (a "read
///   chunk" of arbitrary size), appends them to its receive buffer and then
///   calls [`InstaCodec::decode`] again and again until it returns
///   `Ok(None)` ("no complete frame left").
/// - On **send**, `Framed` calls [`InstaCodec::encode`] to append the bytes
///   of a packet to its send buffer and then writes that buffer to the socket.
///
/// The struct itself holds no data; all state (the buffers) lives in `Framed`.
///
/// Decoding a frame of type `04` always yields [`Packet::Response`], because
/// the client only reads what the camera sends. (Commands and responses
/// share the same layout; the fake camera in the tests relies on that.)
#[derive(Debug, Default)]
pub struct InstaCodec;

impl Decoder for InstaCodec {
    type Item = Packet;
    type Error = CodecError;

    /// Tries to cut one complete frame off the front of `src`.
    ///
    /// `src` is the receive buffer of `Framed`: all bytes received so far
    /// that have not yet been turned into packets. It works like a queue of
    /// bytes: new data is appended at the back, complete frames are removed
    /// from the front.
    ///
    /// Returns
    /// - `Ok(Some(packet))` if a complete frame was at the front; its bytes
    ///   are removed from `src`,
    /// - `Ok(None)` if the frame at the front is still incomplete; `src` is
    ///   left as it is and `Framed` will call again after the next read,
    /// - `Err(BadLength)` if the length field is impossible.
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Packet>, CodecError> {
        // 1. The length field itself has not fully arrived yet.
        if src.len() < 4 {
            return Ok(None);
        }

        // 2. Read the total frame length (including these 4 bytes).
        let len = u32::from_le_bytes([src[0], src[1], src[2], src[3]]) as usize;

        // 3. Sanity check: the smallest valid frame (keepalive) has 7 bytes.
        if !(7..=MAX_FRAME_LEN).contains(&len) {
            return Err(CodecError::BadLength(len));
        }

        // 4. Frame not complete yet. Reserve the missing space so that the
        //    buffer does not have to grow step by step, then wait.
        if src.len() < len {
            src.reserve(len - src.len());
            return Ok(None);
        }

        // 5. Cut exactly this frame off the front. `split_to` does not copy:
        //    `frame` and the rest of `src` keep sharing the same memory.
        let mut frame = src.split_to(len);
        frame.advance(4); // skip the length prefix
        // `freeze` turns the mutable buffer into immutable, shareable `Bytes`.
        Ok(Some(parse_body(frame.freeze())))
    }
}

/// Interprets one frame (without its 4-byte length prefix) as a [`Packet`].
///
/// Looks at the first type byte and extracts the fields at the positions
/// described in the module documentation. `body.slice(..)` creates views into
/// the same memory, so the payload is not copied.
///
/// Frames of type `04` or `01` that are shorter than the 12-byte header are
/// returned as [`Packet::Unknown`] instead of causing an out-of-bounds panic.
///
/// Precondition: `body` is not empty (guaranteed by `decode`, which only
/// accepts frames of at least 7 bytes, i.e. at least 3 bytes after the
/// length prefix).
fn parse_body(body: Bytes) -> Packet {
    let kind = body[0];
    match kind {
        TYPE_SYNC => Packet::Sync,
        TYPE_KEEPALIVE => Packet::Keepalive,
        TYPE_MESSAGE if body.len() >= HEADER_LEN => {
            let code = u16::from_le_bytes([body[3], body[4]]);
            // 24-bit sequence number, padded with a 0 byte to make a u32.
            let seq = u32::from_le_bytes([body[6], body[7], body[8], 0]);
            Packet::Response {
                code,
                seq,
                body: body.slice(HEADER_LEN..),
            }
        }
        TYPE_STREAM if body.len() >= HEADER_LEN => {
            let mut header = [0u8; 9];
            header.copy_from_slice(&body[3..HEADER_LEN]);
            Packet::Stream {
                subtype: body[3],
                header,
                data: body.slice(HEADER_LEN..),
            }
        }
        _ => Packet::Unknown { kind, body },
    }
}

impl Encoder<Packet> for InstaCodec {
    type Error = CodecError;

    /// Appends the bytes of `pkt` (length prefix included) to `dst`, the send
    /// buffer of `Framed`.
    ///
    /// Only the packets a client sends can be encoded: [`Packet::Sync`],
    /// [`Packet::Keepalive`] and [`Packet::Command`]. Anything else is an
    /// error, because the client never has a reason to send it.
    ///
    /// The length prefix is computed as 4 (the prefix itself) + the number
    /// of bytes that follow.
    fn encode(&mut self, pkt: Packet, dst: &mut BytesMut) -> Result<(), CodecError> {
        match pkt {
            Packet::Sync => {
                // 4 length bytes + 3 type bytes + 10 magic bytes = 17
                dst.put_u32_le(4 + 3 + SYNC_MAGIC.len() as u32);
                dst.put_slice(&[TYPE_SYNC, 0, 0]);
                dst.put_slice(SYNC_MAGIC);
            }
            Packet::Keepalive => {
                // 4 length bytes + 3 type bytes = 7
                dst.put_u32_le(4 + 3);
                dst.put_slice(&[TYPE_KEEPALIVE, 0, 0]);
            }
            Packet::Command { code, seq, body } => {
                // Header layout: see module documentation.
                dst.put_u32_le((4 + HEADER_LEN + body.len()) as u32);
                dst.put_slice(&[TYPE_MESSAGE, 0, 0]); // bytes 0..3: type
                dst.put_u16_le(code); //                 bytes 3..5: command code
                dst.put_u8(0x02); //                     byte  5:    constant
                dst.put_slice(&seq.to_le_bytes()[..3]); // bytes 6..9: 24-bit seq
                dst.put_slice(&[0x80, 0x00, 0x00]); //   bytes 9..12: constant
                dst.put_slice(&body); //                 bytes 12..: protobuf
            }
            other => {
                return Err(CodecError::Io(std::io::Error::other(format!(
                    "encoding {other:?} is not supported"
                ))));
            }
        }
        Ok(())
    }
}
