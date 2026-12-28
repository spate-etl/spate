//! A bounded read of a reply body that arrives in frames.

/// The first bytes of a reply body, up to a cap.
///
/// The buffer grows with the bytes that arrive, never from a length the
/// sender declared.
#[derive(Debug)]
pub struct CappedBody {
    bytes: Vec<u8>,
    max: usize,
    over: bool,
}

impl CappedBody {
    /// An empty body that keeps at most `max` bytes.
    #[must_use]
    pub fn new(max: usize) -> Self {
        CappedBody {
            bytes: Vec::new(),
            max,
            over: false,
        }
    }

    /// Appends the part of `frame` that fits under the cap. Returns `false`
    /// once a byte past the cap arrived, and on every call after that.
    #[must_use]
    pub fn push(&mut self, frame: &[u8]) -> bool {
        let room = self.max - self.bytes.len();
        self.over |= frame.len() > room;
        self.bytes
            .extend_from_slice(&frame[..frame.len().min(room)]);
        !self.over
    }

    /// Whether the body holds as many bytes as the cap allows. A body of
    /// exactly that many is full, and [`push`](Self::push) returned `true`
    /// for it.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.bytes.len() == self.max
    }

    /// The bytes kept.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pushes `frames` into a body capped at 4 bytes. Returns what each push
    /// answered and the bytes kept.
    fn capped_at_4(frames: &[&[u8]]) -> (Vec<bool>, Vec<u8>) {
        let mut body = CappedBody::new(4);
        let answers = frames.iter().map(|frame| body.push(frame)).collect();
        (answers, body.into_bytes())
    }

    /// A body of exactly the cap is kept whole, in one frame or several, and
    /// an empty frame after it is not past the cap.
    #[test]
    fn a_body_at_the_cap_is_whole() {
        assert_eq!(capped_at_4(&[b"abcd"]), (vec![true], b"abcd".to_vec()));
        assert_eq!(
            capped_at_4(&[b"ab", b"cd", b""]),
            (vec![true; 3], b"abcd".to_vec())
        );
    }

    /// The byte past the cap is dropped and reported, inside a frame or as a
    /// frame of its own.
    #[test]
    fn a_byte_past_the_cap_is_dropped_and_reported() {
        assert_eq!(capped_at_4(&[b"abcde"]), (vec![false], b"abcd".to_vec()));
        assert_eq!(
            capped_at_4(&[b"ab", b"cde"]),
            (vec![true, false], b"abcd".to_vec())
        );
        assert_eq!(
            capped_at_4(&[b"abcd", b"e"]),
            (vec![true, false], b"abcd".to_vec())
        );
    }

    /// Every push after the cap was passed answers `false` and keeps nothing,
    /// an empty frame included.
    #[test]
    fn a_push_past_the_cap_keeps_nothing() {
        assert_eq!(
            capped_at_4(&[b"abcde", b"", b"fgh"]),
            (vec![false; 3], b"abcd".to_vec())
        );
    }

    /// A body is full from its last byte under the cap on.
    #[test]
    fn a_body_is_full_at_the_cap() {
        let mut body = CappedBody::new(4);
        assert!(body.push(b"abc"));
        assert!(!body.is_full());
        assert!(body.push(b"d"));
        assert!(body.is_full());
        assert!(!body.push(b"e"));
        assert!(body.is_full());
    }
}
