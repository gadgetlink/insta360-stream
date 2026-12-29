//! Hand-encoded protobuf messages.
//!
//! The body of a command frame (see [`crate::protocol`]) is a
//! [Protocol Buffers](https://protobuf.dev) message. The camera uses proto3
//! messages from the package `insta360.messages`, whose definitions were
//! extracted from the official Android app by the projects listed in the
//! README.
//!
//! Normally one would generate Rust code from the `.proto` files with
//! `prost-build`, which needs the `protoc` compiler at build time. This
//! library only needs one message with a few simple fields, so it encodes
//! them by hand with the tiny [`PbWriter`] instead.
//!
//! # Protobuf in a nutshell
//!
//! A protobuf message is a sequence of fields. Each field is written as
//!
//! ```text
//! key = (field number << 3) | wire type     encoded as a varint
//! value                                     encoding depends on the wire type
//! ```
//!
//! - wire type 0 (*varint*): integers, bools and enums. The value follows as a
//!   varint.
//! - wire type 2 (*length-delimited*): strings, byte arrays, nested messages.
//!   A varint with the length follows, then the raw bytes.
//!
//! A *varint* stores an integer in 7-bit groups, least significant group
//! first. The top bit of each byte says "another byte follows". Small numbers
//! therefore take one byte: `40` → `0x28`, `300` → `0xac 0x02`.
//!
//! In proto3, fields with their default value (0, false, empty) are simply
//! not written; the receiver assumes the default for missing fields.
//!
//! Example: field 6 (`videoBitrate`) with value 40 is the key
//! `(6 << 3) | 0 = 0x30` followed by the value `0x28`.

/// Minimal proto3 writer for the field types this library needs: unsigned
/// integers, bools, enums (wire type 0) and byte arrays (wire type 2).
///
/// Usage: create it, add fields in any order (by convention in field number
/// order), then take the result with [`PbWriter::finish`]. The methods return
/// `&mut Self`, so calls can be chained:
///
/// ```
/// use insta360_stream::messages::PbWriter;
/// let bytes = PbWriter::new().bool(2, true).uint(6, 40).finish();
/// assert_eq!(bytes, vec![0x10, 0x01, 0x30, 0x28]);
/// ```
#[derive(Debug, Default)]
pub struct PbWriter {
    /// The encoded message built so far.
    buf: Vec<u8>,
}

impl PbWriter {
    /// Creates an empty writer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends `v` as a varint (see the module documentation).
    ///
    /// Takes the lowest 7 bits, sets the top bit if more bits remain, and
    /// repeats with the value shifted right by 7.
    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            // `as u8` keeps the lowest 8 bits; `| 0x80` sets the
            // "more bytes follow" flag.
            self.buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8); // last byte, top bit is 0
    }

    /// Appends the key of a field: field number and wire type packed into
    /// one varint.
    fn key(&mut self, field: u32, wire_type: u8) {
        self.varint(((field as u64) << 3) | wire_type as u64);
    }

    /// Appends an unsigned integer or enum field (`uint32`, `uint64`, enum).
    ///
    /// - `field`: the field number from the `.proto` definition
    /// - `v`: the value; enums are passed as their numeric value
    ///
    /// A value of 0 is the proto3 default and therefore not written at all.
    pub fn uint(&mut self, field: u32, v: u64) -> &mut Self {
        if v != 0 {
            self.key(field, 0);
            self.varint(v);
        }
        self
    }

    /// Appends a `bool` field. Protobuf encodes bools as the integers 0 and 1,
    /// so this is [`PbWriter::uint`] with `false` → 0 (omitted), `true` → 1.
    pub fn bool(&mut self, field: u32, v: bool) -> &mut Self {
        self.uint(field, v as u64)
    }

    /// Appends a `bytes`, `string` or nested-message field: key, length, raw
    /// bytes. For a nested message, pass the output of another `PbWriter`.
    ///
    /// Unlike the other methods, this always writes the field, even if `v`
    /// is empty. Not used by the library yet.
    pub fn bytes(&mut self, field: u32, v: &[u8]) -> &mut Self {
        self.key(field, 2);
        self.varint(v.len() as u64);
        self.buf.extend_from_slice(v);
        self
    }

    /// Returns the encoded message and leaves the writer empty.
    ///
    /// Takes `&mut self` instead of `self` so that it can be called at the end
    /// of a method chain (`PbWriter::new().uint(..).finish()`).
    /// `std::mem::take` moves the buffer out and puts an empty `Vec` in its
    /// place, without copying.
    pub fn finish(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.buf)
    }
}

/// Preview resolution, the enum `insta360.messages.VideoResolution` of the
/// camera protocol.
///
/// The numbers (`= 0`, `= 2`, ...) are the values the camera expects on the
/// wire; they are fixed by the protocol and must not be changed. The full
/// enum has about 80 entries; this is the subset that makes sense for a
/// preview. Names: `Res<width>x<height>P<frames per second>`.
///
/// For the 360° X5 the 2:1 resolutions (e.g. 1920x960) contain both
/// fisheye images side by side. Which of these the X5 actually supports has
/// not been tested; 1920x960 is the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum VideoResolution {
    Res3840x1920P30 = 0,
    Res2560x1280P30 = 1,
    Res1920x960P30 = 2,
    Res1440x720P30 = 9,
    Res960x480P30 = 14,
    Res720x360P30 = 17,
    Res480x240P30 = 18,
    Res1920x1080P30 = 29,
    Res424x240P15 = 34,
    Res1024x512P30 = 35,
    Res640x320P30 = 36,
}

impl VideoResolution {
    /// All supported resolutions with their names as accepted by
    /// [`str::parse`] (e.g. `"1920x960".parse()`). Used by the `FromStr`
    /// implementation below and for its error message.
    pub const ALL: &[(&str, VideoResolution)] = &[
        ("3840x1920", Self::Res3840x1920P30),
        ("2560x1280", Self::Res2560x1280P30),
        ("1920x960", Self::Res1920x960P30),
        ("1440x720", Self::Res1440x720P30),
        ("1024x512", Self::Res1024x512P30),
        ("960x480", Self::Res960x480P30),
        ("720x360", Self::Res720x360P30),
        ("640x320", Self::Res640x320P30),
        ("480x240", Self::Res480x240P30),
        ("1920x1080", Self::Res1920x1080P30),
        ("424x240", Self::Res424x240P15),
    ];
}

/// Parsing from text such as `"1920x960"`.
///
/// Implementing the standard trait `FromStr` makes `"1920x960".parse()` work
/// and lets command line parsers like `clap` convert `--resolution 1920x960`
/// automatically.
impl std::str::FromStr for VideoResolution {
    type Err = String;

    /// Looks `s` up in [`VideoResolution::ALL`]. If it is not found, the
    /// error message lists all valid names.
    fn from_str(s: &str) -> Result<Self, String> {
        Self::ALL
            .iter()
            .find(|(name, _)| *name == s)
            .map(|(_, r)| *r)
            .ok_or_else(|| {
                let names: Vec<_> = Self::ALL.iter().map(|(n, _)| *n).collect();
                format!(
                    "unknown resolution '{s}', expected one of: {}",
                    names.join(", ")
                )
            })
    }
}

/// Parameters of the `START_LIVE_STREAM` command, the protobuf message
/// `insta360.messages.StartLiveStream`.
///
/// Full definition (field numbers after `=`):
///
/// ```proto
/// message StartLiveStream {
///   bool enableAudio = 1;  bool enableVideo = 2;  AACBSType audioType = 3;
///   uint32 audioSampleRate = 4;  uint32 audioBitrate = 5;
///   uint32 videoBitrate = 6;  VideoResolution resolution = 7;
///   bool enableGyro = 8;  uint32 videoBitrate1 = 9;
///   VideoResolution resolution1 = 10;  uint32 previewStreamNum = 11;
///   bool enableRotate = 12;  bool isForLive = 13;
/// }
/// ```
///
/// Only the fields the official app sets are represented here. The camera
/// can deliver a second, smaller preview stream (`resolution1`,
/// `video_bitrate1`); `preview_stream_num = 1` asks for only the first one.
///
/// Create it with `StartLiveStream::default()` (the app's values) and change
/// single fields if needed:
///
/// ```
/// use insta360_stream::messages::{StartLiveStream, VideoResolution};
/// let params = StartLiveStream {
///     resolution: VideoResolution::Res1440x720P30,
///     ..Default::default()
/// };
/// ```
#[derive(Debug, Clone)]
pub struct StartLiveStream {
    /// Include audio in the stream. Off, since the library does not handle
    /// audio.
    pub enable_audio: bool,
    /// Include video in the stream.
    pub enable_video: bool,
    /// Bitrate of the main preview stream. The unit is not documented; 40 is
    /// what the official app sends.
    pub video_bitrate: u32,
    /// Resolution of the main preview stream.
    pub resolution: VideoResolution,
    /// Include gyroscope data (as stream frames with their own sub type).
    pub enable_gyro: bool,
    /// Bitrate of the secondary preview stream.
    pub video_bitrate1: u32,
    /// Resolution of the secondary preview stream.
    pub resolution1: VideoResolution,
    /// Number of preview streams the camera should send (1 = only the main
    /// stream).
    pub preview_stream_num: u32,
}

impl Default for StartLiveStream {
    /// The parameters the official app uses for its preview: video only,
    /// 1920x960 at 30 fps, bitrate 40, one stream.
    fn default() -> Self {
        Self {
            enable_audio: false,
            enable_video: true,
            video_bitrate: 40,
            resolution: VideoResolution::Res1920x960P30,
            enable_gyro: false,
            video_bitrate1: 40,
            resolution1: VideoResolution::Res424x240P15,
            preview_stream_num: 1,
        }
    }
}

impl StartLiveStream {
    /// Encodes the parameters as protobuf bytes, ready to be used as the body
    /// of a `START_LIVE_STREAM` command.
    ///
    /// The numbers are the field numbers from the `.proto` definition above.
    /// Fields that are 0/false are omitted (proto3 default). With the default
    /// values the result is
    /// `10 01 30 28 38 02 48 28 50 22 58 01` (12 bytes).
    pub fn encode(&self) -> Vec<u8> {
        PbWriter::new()
            .bool(1, self.enable_audio)
            .bool(2, self.enable_video)
            .uint(6, self.video_bitrate as u64)
            .uint(7, self.resolution as u64) // enum → its numeric value
            .bool(8, self.enable_gyro)
            .uint(9, self.video_bitrate1 as u64)
            .uint(10, self.resolution1 as u64)
            .uint(11, self.preview_stream_num as u64)
            .finish()
    }
}
