//! Pausing the live view: holds pictures back and decides when to continue.
//!
//! Knows neither the player nor the clock. The time is passed in, so that the
//! tests need no waiting.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use bytes::Bytes;
use insta360_stream::video;
use tracing::{info, warn};

/// How far a pause may fall behind the live picture. Then it ends by itself.
pub const PAUSE_LIMIT: Duration = Duration::from_secs(10);
/// How far a player that is too slow may fall behind without a pause.
const LIVE_LIMIT: Duration = Duration::from_secs(2);

/// Pictures on their way to the player.
///
/// The delay behind the live picture is the age of the oldest picture in here.
/// After a pause the player gets all of them as fast as it can show them, and
/// so catches up in fast motion. Pausing again meanwhile only lasts until the
/// delay reaches [`PAUSE_LIMIT`] again.
#[derive(Default)]
pub struct PauseBuffer {
    /// Each picture with the time it arrived.
    pictures: VecDeque<(Instant, Bytes)>,
    paused: bool,
    /// Whether the delay comes from a pause.
    catching_up: bool,
    /// Pictures were skipped: decoding can only start at parameter sets.
    skipping: bool,
}

impl PauseBuffer {
    /// Adds a picture that arrived at `now`. Ends a pause at the limit.
    ///
    /// If the player is too slow even without a pause, pictures are skipped up
    /// to the last parameter sets, which the X5 sends once per second.
    pub fn push(&mut self, picture: Bytes, now: Instant) {
        if self.skipping && video::detect_codec(&picture).is_none() {
            return;
        }
        self.skipping = false;
        self.pictures.push_back((now, picture));

        let delay = self.delay(now);
        if self.paused {
            if delay >= PAUSE_LIMIT {
                info!("{} s behind, continuing", PAUSE_LIMIT.as_secs());
                self.resume();
            }
            return;
        }
        let limit = if self.catching_up {
            2 * PAUSE_LIMIT
        } else {
            LIVE_LIMIT
        };
        if delay > limit {
            warn!("player is too slow, skipping to the live picture");
            self.skip_to_live();
        }
    }

    /// Pauses or continues.
    pub fn toggle(&mut self) {
        if self.paused {
            info!("continuing");
            self.resume();
        } else {
            info!("paused, continues at {} s behind", PAUSE_LIMIT.as_secs());
            self.paused = true;
        }
    }

    /// The next picture for the player, `None` during a pause. It stays in
    /// here until [`pop`](Self::pop).
    pub fn next(&self) -> Option<&Bytes> {
        if self.paused {
            return None;
        }
        self.pictures.front().map(|(_, picture)| picture)
    }

    /// Removes the picture returned by [`next`](Self::next).
    pub fn pop(&mut self) {
        self.pictures.pop_front();
        if self.pictures.is_empty() {
            self.catching_up = false;
        }
    }

    fn delay(&self, now: Instant) -> Duration {
        self.pictures
            .front()
            .map_or(Duration::ZERO, |(arrived, _)| now - *arrived)
    }

    fn resume(&mut self) {
        self.paused = false;
        self.catching_up = !self.pictures.is_empty();
    }

    fn skip_to_live(&mut self) {
        self.catching_up = false;
        let start = self
            .pictures
            .iter()
            .rposition(|(_, picture)| video::detect_codec(picture).is_some());
        match start {
            Some(start) if start > 0 => drop(self.pictures.drain(..start)),
            _ => {
                self.pictures.clear();
                self.skipping = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{VIDEO_P, VIDEO_SPS};

    /// A stream with 10 pictures per second, parameter sets once per second.
    struct Stream {
        buffer: PauseBuffer,
        start: Instant,
        sent: u32,
        shown: u32,
    }

    impl Stream {
        fn new() -> Self {
            Self {
                buffer: PauseBuffer::default(),
                start: Instant::now(),
                sent: 0,
                shown: 0,
            }
        }

        /// Receives `count` pictures. The player can show up to `speed`
        /// pictures for each of them.
        fn receive(&mut self, count: u32, speed: u32) {
            for _ in 0..count {
                let nal = if self.sent.is_multiple_of(10) {
                    VIDEO_SPS
                } else {
                    VIDEO_P
                };
                let now = self.start + self.sent * Duration::from_millis(100);
                self.buffer.push(Bytes::from_static(nal), now);
                self.sent += 1;
                for _ in 0..speed {
                    if self.buffer.next().is_some() {
                        self.buffer.pop();
                        self.shown += 1;
                    }
                }
            }
        }

        fn behind(&self) -> u32 {
            self.sent - self.shown
        }
    }

    #[test]
    fn pictures_pass_without_a_pause() {
        let mut stream = Stream::new();
        stream.receive(50, 1);
        assert_eq!(stream.behind(), 0);
    }

    #[test]
    fn continuing_shows_every_picture() {
        let mut stream = Stream::new();
        stream.receive(5, 4);
        stream.buffer.toggle();
        stream.receive(50, 4);
        assert_eq!(stream.behind(), 50);

        stream.buffer.toggle();
        stream.receive(20, 4);

        assert_eq!(stream.behind(), 0);
    }

    #[test]
    fn pause_ends_at_the_limit() {
        let mut stream = Stream::new();
        stream.receive(5, 4);
        stream.buffer.toggle();
        stream.receive(100, 4);
        assert_eq!(stream.behind(), 100, "still paused after 9.9 s");

        stream.receive(1, 4);
        assert_eq!(stream.behind(), 97, "must continue after 10 s");
        stream.receive(40, 4);
        assert_eq!(stream.behind(), 0);
    }

    #[test]
    fn second_pause_counts_the_remaining_delay() {
        let mut stream = Stream::new();
        stream.buffer.toggle();
        stream.receive(80, 4);
        stream.buffer.toggle();
        stream.receive(10, 4);
        assert_eq!(stream.behind(), 50, "caught up from 8 s to 5 s");

        stream.buffer.toggle();
        stream.receive(50, 4);
        assert_eq!(stream.behind(), 100, "paused for another 5 s");
        stream.receive(1, 4);
        assert_eq!(stream.behind(), 97, "then the limit is reached again");
    }

    #[test]
    fn slow_player_skips_to_the_last_parameter_sets() {
        let mut stream = Stream::new();
        stream.receive(21, 0);
        assert_eq!(stream.buffer.pictures.len(), 21);
        stream.receive(1, 0);

        assert_eq!(stream.buffer.pictures.len(), 2);
        assert_eq!(stream.buffer.next().unwrap(), VIDEO_SPS);
    }

    #[test]
    fn skipping_without_parameter_sets_waits_for_the_next_ones() {
        let mut buffer = PauseBuffer::default();
        let start = Instant::now();
        let p = Bytes::from_static(VIDEO_P);
        buffer.push(p.clone(), start);
        buffer.push(p.clone(), start + 2 * LIVE_LIMIT);
        assert!(buffer.next().is_none());
        buffer.push(p, start + 2 * LIVE_LIMIT);
        assert!(buffer.next().is_none());

        buffer.push(Bytes::from_static(VIDEO_SPS), start + 2 * LIVE_LIMIT);
        assert_eq!(buffer.next().unwrap(), VIDEO_SPS);
    }

    #[test]
    fn buffer_is_limited_if_the_player_hangs_after_a_pause() {
        let mut stream = Stream::new();
        stream.buffer.toggle();
        stream.receive(1000, 0);
        assert!(stream.buffer.pictures.len() <= 201);
    }
}
