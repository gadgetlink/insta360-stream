//! Small helpers for the Annex-B video stream.
//!
//! # Background: H.264 / H.265 in Annex-B format
//!
//! The camera sends its preview as an H.264 (on the X5) elementary stream in
//! *Annex-B* format. Such a stream is a sequence of *NAL units* (network
//! abstraction layer units), each preceded by a *start code*:
//!
//! ```text
//! 00 00 00 01 [NAL unit] 00 00 00 01 [NAL unit] 00 00 01 [NAL unit] ...
//! ```
//!
//! (The start code is `00 00 01`, sometimes with an extra leading `00`.)
//! The first byte of each NAL unit, the *NAL header*, says what the unit
//! contains, e.g. a parameter set (resolution, profile, ...) or a slice of a
//! picture.
//!
//! A decoder cannot start in the middle of a stream: it first needs the
//! parameter sets (SPS, and for H.265 also VPS). These come at the
//! beginning of the stream and before every key frame.
//!
//! This module does not decode video. It only looks at NAL headers to find
//! out which codec the stream uses and whether the parameter sets have
//! arrived yet.

/// Video codec of the elementary stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    /// H.264 / AVC. Used by the X5 preview.
    H264,
    /// H.265 / HEVC. Used by some other Insta360 models (e.g. the GO Ultra).
    H265,
}

impl Codec {
    /// Format name as understood by ffmpeg/ffplay `-f`, needed when feeding
    /// a raw stream through a pipe (where ffmpeg cannot guess the format from
    /// a file name): `ffplay -f h264 -i pipe:0`.
    pub fn ffmpeg_format(self) -> &'static str {
        match self {
            Codec::H264 => "h264",
            Codec::H265 => "hevc",
        }
    }
}

/// Finds all NAL units in an Annex-B buffer and returns the first two bytes
/// of each one's header as `(first, second)`.
///
/// Searches for the start code `00 00 01` (which also matches the 4-byte
/// form `00 00 00 01`, since that ends with the same three bytes) and returns
/// the two bytes following it. If the buffer ends right after the first
/// header byte, the second is returned as 0.
///
/// This is an *iterator*: it is lazy and only scans as far as the caller
/// asks for the next element. `std::iter::from_fn` builds an iterator from a
/// closure that is called for every `next()`; the closure remembers the scan
/// position `i` between calls.
///
/// Limitation: a start code split across two buffers (e.g. two separate
/// stream packets) is not found.
///
/// ```
/// use insta360_stream::video::nal_headers;
/// let data = [0, 0, 0, 1, 0x67, 0x64, 0, 0, 1, 0x68, 0xee];
/// let headers: Vec<_> = nal_headers(&data).collect();
/// assert_eq!(headers, vec![(0x67, 0x64), (0x68, 0xee)]);
/// ```
pub fn nal_headers(data: &[u8]) -> impl Iterator<Item = (u8, u8)> + '_ {
    let mut i = 0;
    std::iter::from_fn(move || {
        // `i + 3 < len` ensures that at least one byte follows the start code.
        while i + 3 < data.len() {
            if data[i] == 0 && data[i + 1] == 0 && data[i + 2] == 1 {
                i += 3; // `i` now points at the NAL header
                return Some((data[i], data.get(i + 1).copied().unwrap_or(0)));
            }
            i += 1;
        }
        None // no further start code
    })
}

/// Detects the codec from the parameter sets in `data`, if `data` contains
/// any.
///
/// Returns `Some(Codec::H264)` if an H.264 SPS is found, `Some(Codec::H265)`
/// if an H.265 VPS or SPS is found, and `None` otherwise. `None` does *not*
/// mean "unknown codec" but "no parameter set in this piece". Callers
/// therefore check packet after packet until the first `Some`; from then on
/// a decoder can start (data before it would be undecodable anyway).
///
/// The two codecs have different NAL header layouts:
///
/// ```text
/// H.264, 1 byte:   [F | NRI (2 bit) | type (5 bit)]          SPS: type 7
/// H.265, 2 bytes:  [F | type (6 bit) | layer id (1 of 6 bit)]
///                  [layer id (5 bit) | temporal id + 1 (3 bit)]
///                                                     VPS: type 32, SPS: 33
/// F = "forbidden zero bit", always 0 in a valid header
/// ```
///
/// Because the same byte can look valid in both layouts, the checks are
/// chosen so that they do not confuse the two (see the comments in the code).
/// Only exception: H.264 data partitions (type 2, `0x42`), which exist only in
/// the rarely used Extended profile, can look like an H.265 SPS.
pub fn detect_codec(data: &[u8]) -> Option<Codec> {
    for (h, h2) in nal_headers(data) {
        if h & 0x80 != 0 {
            continue; // forbidden_zero_bit set: not a NAL header
        }
        // H.264: type in the low 5 bits, SPS = 7 (0x67, 0x27, ...). An H.265
        // header with layer id 0 is always even, so this cannot collide.
        if h & 0x1f == 7 {
            return Some(Codec::H264);
        }
        // H.265: 0x40 = VPS (type 32), 0x42 = SPS (type 33), both with layer
        // id 0; second byte is layer id 0 / temporal_id_plus1 = 1, i.e. 0x01.
        // The whole first byte is compared, not only the type bits: an H.264
        // P slice (0x41) has the same type bits as a VPS, and its second byte
        // can be 0x01 too.
        if matches!(h, 0x40 | 0x42) && h2 == 0x01 {
            return Some(Codec::H265);
        }
    }
    None
}
