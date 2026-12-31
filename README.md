# insta360-stream

A Rust library for receiving the live preview stream of an **Insta360 X5** over Wi-Fi.

> **Unofficial project.** It is not affiliated with, endorsed by or supported by
> Insta360 / Arashi Vision Inc. "Insta360" and "X5" are trademarks of their
> respective owners and are used here only to describe compatibility.
>
> The library uses an undocumented, reverse-engineered protocol. A firmware
> update of the camera may break it at any time.

## Status

| What | State |
|---|---|
| Joining the camera's Wi-Fi hotspot (Linux, NetworkManager) | tested on the real X5 |
| Connection handshake, starting the live preview | tested on the real X5 |
| Live view via `mpv` (example program) | tested only against the simulated camera |
| Recording the raw stream to a file | tested only against the simulated camera |
| Preview resolutions other than the default | not tested |
| Long-running sessions (hours) | not tested |
| Other Insta360 models | not tested |

Tested on Linux (Fedora). The camera's firmware version was not recorded.

## Features

- Async client ([tokio](https://tokio.rs)) for the camera's control/preview channel (`192.168.42.1:6666`)
- Starts and stops the live preview and keeps it running
- Delivers the video as a raw H.264 Annex-B elementary stream (dual fisheye, not stitched)
- Finds the camera's hotspot and joins it with [`wifi-join`](https://github.com/gadgetlink/wifi-join) (Linux only)
- Example program for live view and recording

## Requirements

- Rust 1.88 or newer
- The computer must be connected to the **camera's own Wi-Fi hotspot**. The
  camera only serves the preview to clients associated with its hotspot. Enable
  Wi-Fi on the camera first. The SSID looks like `X5 XXXXXX.OSC`; the password is
  shown in the camera's Wi-Fi settings.
- Optional: NetworkManager (`nmcli`) for joining the hotspot from the program
- Optional: [`mpv`](https://mpv.io) for the example program's live view

While connected to the camera's hotspot, the computer has no internet access.

## Usage

### As a library

```toml
[dependencies]
insta360-stream = { git = "https://github.com/gadgetlink/insta360-stream" }
tokio = { version = "1", features = ["full"] }
```

```rust
use insta360_stream::{client::{Camera, Config}, messages::StartLiveStream, protocol};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (cam, mut stream, _notifications) =
        Camera::connect(protocol::DEFAULT_ADDR, Config::default()).await?;
    cam.start_live_stream(Some(&StartLiveStream::default())).await?;

    while let Some(pkt) = stream.recv().await {
        if pkt.subtype == protocol::STREAM_VIDEO {
            // pkt.data: H.264 Annex-B data – decode, store or forward it
        }
    }
    Ok(())
}
```

The library logs via [`tracing`](https://docs.rs/tracing); install a subscriber
(e.g. `tracing_subscriber::fmt::init()`) to see its messages.

### Example program

```sh
# the hotspot password (shown in the camera's Wi-Fi settings),
# only needed the first time
export INSTA360_WIFI_PASSWORD=<password>

# join the hotspot and show the live preview; space pauses for up to
# 10 seconds, f switches to fullscreen, q quits
cargo run --example live_view -- --wifi --play

# record 20 seconds of raw video
cargo run --example live_view -- --wifi -o x5.h264 --duration 20

# view a recording as an equirectangular panorama
mpv '--vf=lavfi=[v360=dfisheye:e]' x5.h264

# all options
cargo run --example live_view -- --help
```

Set `RUST_LOG=insta360_stream=debug` for detailed protocol logs.

## How it works

The camera runs a TCP service on port 6666. Every frame is
`[u32 little-endian length][3-byte type][payload]`:

| Type | Meaning |
|---|---|
| `06 00 00` | sync handshake, followed by the ASCII magic `syNceNdinS` |
| `05 00 00` | keepalive, sent by both sides every 2 s |
| `04 00 00` | command / response: 12-byte header (command code, 24-bit sequence number) + protobuf body |
| `01 00 00` | stream data: 12-byte header (sub type `0x20` = video) + Annex-B video |

After the handshake the client sends `START_LIVE_STREAM` (command 1). Two
details matter on the X5:

- Setup commands must be paced (~80 ms apart). Sent in a burst, they are
  acknowledged but the video never starts.
- The camera stops streaming after a few seconds unless the client keeps
  sending commands with increasing sequence numbers; the client polls the
  capture status once per second.

Module overview:

| Module | Purpose |
|---|---|
| `protocol` | frame format, encoder/decoder (`tokio_util` codec) |
| `messages` | hand-encoded protobuf messages (`StartLiveStream`) |
| `client` | `Camera` handle; a background task handles keepalives, request/response matching and keeping the stream alive |
| `video` | H.264 / H.265 detection |
| `wifi` | finding the camera's hotspot; joining is done by the crate `wifi-join` |

### Data flow

Three different things are easily confused, so this section uses fixed terms:

- **TCP byte stream:** TCP delivers one continuous stream of bytes, in order.
  Internally it transmits *segments*, but the operating system reassembles
  them; the program never sees them.
- **Read chunk:** whatever a single read from the socket returns, i.e. all
  bytes that arrived since the last read. Its size is arbitrary and unrelated
  to the protocol; a chunk can end in the middle of a frame.
- **Frame:** one unit of the camera protocol (`[length][type][header][payload]`,
  see above). Only this library knows where frames begin and end.

On the way from the camera to the user's code the data passes three queues:

```
camera ──► [1] OS socket receive buffer        queue of bytes      (operating system)
             │  read → read chunk                                  (tokio)
             ▼
           [2] BytesMut receive buffer         queue of bytes      (tokio-util Framed)
             │  cut off complete frames                            (InstaCodec, this library)
             ▼
           [3] dispatch by frame type                              (client background task)
                 ├─ stream frames ─────► mpsc channel ──► stream.recv()
                 ├─ command responses ─► oneshot channel ──► the waiting request()
                 ├─ notifications ─────► mpsc channel ──► notifications.recv()
                 └─ keepalive / sync ──► consumed
```

Division of labour:

| Step | Done by |
|---|---|
| Receiving TCP data, ordering, retransmission | operating system |
| Reading from the socket without blocking, timers, channels | tokio |
| Buffering read chunks, calling the decoder until no complete frame is left | tokio-util (`Framed`) |
| Deciding where a frame ends (`InstaCodec::decode`) | this library, `protocol.rs` |
| Keepalives, status polling, matching responses to requests, dispatching frames | this library, `client.rs` (`run_connection`) |

How `InstaCodec::decode` cuts frames out of queue [2]:

1. Fewer than 4 bytes buffered: wait for more.
2. Read the first 4 bytes as `len` (u32 little-endian; the total frame length
   including these 4 bytes).
3. `len` below 7 or above 16 MiB: the stream is out of sync, the connection
   fails with an error.
4. Fewer than `len` bytes buffered: the frame is incomplete, wait for more.
5. Split off exactly `len` bytes from the front. The next frame starts right
   after it.

Frames are cut out of the buffer with the [`bytes`](https://docs.rs/bytes)
crate: `Bytes` is a reference-counted view into the receive buffer, so
splitting off a frame and skipping its header moves pointers instead of
copying video data.

**The library does not parse the video.** For a stream frame with sub type
`0x20` everything after the 12-byte header is passed on unchanged as
`StreamPacket::data`. H.264 has its own unit boundaries (NAL units, each
starting with `00 00 01` or `00 00 00 01`); a decoder such as ffmpeg finds
them itself in the concatenated payloads. Whether one frame always carries
exactly one video picture, or large pictures span several frames, has not
been examined.

## Tests

```sh
cargo test
```

The tests in `tests/` and `examples/` need no camera. `tests/client.rs` runs the client
against a simulated camera (`tests/common/mod.rs`) on localhost. They check
that the client is consistent with the protocol as described above, not that
the real camera behaves that way.

## Acknowledgements

The protocol knowledge this library is based on comes from the community
reverse-engineering work below. No code was copied from these projects; the
library is an independent implementation of the protocol facts they document.

| Project | License | Used for |
|---|---|---|
| [RigacciOrg/insta360-wifi-api](https://github.com/RigacciOrg/insta360-wifi-api) | GPL-3.0 | packet header layout, command and response codes, fields of the `StartLiveStream` message, resolution enum values |
| [Gallofok/insta360-x5-remote](https://github.com/Gallofok/insta360-x5-remote) | own license | X5-specific details: video sub type `0x20`, command pacing, keeping the stream alive |
| [Daiki-Iijima/insta360-go-ultra-sdk](https://github.com/Daiki-Iijima/insta360-go-ultra-sdk) | none stated | connection sequence, offset of the video payload |

Thanks to the authors of these projects.

## Use of AI

This project was developed with substantial help from an AI assistant
(Claude by Anthropic, via Claude Code): researching the protocol, designing
the architecture, writing the code and the tests. Commits made with the
assistant carry a `Co-Authored-By: Claude` trailer. The library was reviewed
and tested by the author on a real Insta360 X5.

## Legal notes

- The library implements a network protocol for interoperability with a
  camera the user owns. It does not modify the camera's firmware, does not
  gain root access and does not circumvent any copy protection; it connects
  with the regular Wi-Fi password like the official app does.
- Message field names and enum values in `src/messages.rs` correspond to the
  interface definitions used by the official app, as documented by the
  projects above. They are reproduced only as far as needed for
  interoperability.

## License

Not decided yet.
