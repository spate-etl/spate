//! The SIMD search: each block of the buffer is compared once against every
//! structural byte, and a search walks the set bits of the block's masks.
//! `memchr` loads and compares a block again on each call, which costs most
//! when a field ends every few bytes.
//!
//! NEON on aarch64. AVX2 on x86_64 when the CPU has it, else SSE2. Other
//! targets search with `memchr`.

use super::{Find, Needles, Stops};
#[cfg(target_arch = "aarch64")]
use core::arch::aarch64::uint8x16_t;
#[cfg(target_arch = "x86_64")]
use core::arch::x86_64::{__m128i, __m256i};

/// One set bit per matching byte of a block, per structural byte, in
/// [`Stops`] order: delimiter, line feed, quote, escape. NEON gives each byte
/// four bits and sets one of them, so a byte's index is its bit's index
/// shifted right by [`Block::SHIFT`].
type Masks = [u64; 4];

/// One SIMD width.
pub(crate) trait Block {
    /// Bytes in a block.
    const N: usize;
    /// log2 of the mask bits per byte.
    const SHIFT: u32;
    /// Each structural byte, broadcast to every lane.
    type Splats: Copy;
    /// # Safety
    /// The CPU has the instructions the block uses.
    unsafe fn splats(n: Needles) -> Self::Splats;
    /// # Safety
    /// `p` is valid for `N` reads, and the CPU has the instructions the
    /// block uses.
    unsafe fn masks(p: *const u8, s: &Self::Splats) -> Masks;
}

#[cfg(target_arch = "aarch64")]
pub(crate) struct Neon;

#[cfg(target_arch = "aarch64")]
impl Block for Neon {
    const N: usize = 16;
    const SHIFT: u32 = 2;
    type Splats = [uint8x16_t; 4];

    #[inline(always)]
    unsafe fn splats(n: Needles) -> Self::Splats {
        use core::arch::aarch64::vdupq_n_u8;
        // SAFETY: NEON is in the aarch64 baseline.
        unsafe {
            [
                vdupq_n_u8(n.delimiter),
                vdupq_n_u8(super::LF),
                vdupq_n_u8(n.quote),
                vdupq_n_u8(n.escape),
            ]
        }
    }

    #[inline(always)]
    unsafe fn masks(p: *const u8, s: &Self::Splats) -> Masks {
        use core::arch::aarch64::{
            vceqq_u8, vget_lane_u64, vld1q_u8, vreinterpret_u64_u8, vreinterpretq_u16_u8,
            vshrn_n_u16,
        };
        // Narrows each 0x00 or 0xFF lane to a nibble, so a block's matches
        // fit one u64; one bit of each nibble is kept.
        #[inline(always)]
        fn movemask(v: uint8x16_t) -> u64 {
            // SAFETY: NEON is in the aarch64 baseline, and these touch only
            // registers.
            unsafe {
                let n = vshrn_n_u16(vreinterpretq_u16_u8(v), 4);
                vget_lane_u64(vreinterpret_u64_u8(n), 0) & 0x8888_8888_8888_8888
            }
        }
        // SAFETY: the caller guarantees 16 readable bytes at `p`, and NEON is
        // in the aarch64 baseline.
        unsafe {
            let v = vld1q_u8(p);
            [
                movemask(vceqq_u8(v, s[0])),
                movemask(vceqq_u8(v, s[1])),
                movemask(vceqq_u8(v, s[2])),
                movemask(vceqq_u8(v, s[3])),
            ]
        }
    }
}

#[cfg(target_arch = "x86_64")]
pub(crate) struct Sse2;

#[cfg(target_arch = "x86_64")]
impl Block for Sse2 {
    const N: usize = 16;
    const SHIFT: u32 = 0;
    type Splats = [__m128i; 4];

    #[inline(always)]
    unsafe fn splats(n: Needles) -> Self::Splats {
        use core::arch::x86_64::_mm_set1_epi8;
        // SAFETY: SSE2 is in the x86_64 baseline.
        unsafe {
            [
                _mm_set1_epi8(n.delimiter as i8),
                _mm_set1_epi8(super::LF as i8),
                _mm_set1_epi8(n.quote as i8),
                _mm_set1_epi8(n.escape as i8),
            ]
        }
    }

    #[inline(always)]
    unsafe fn masks(p: *const u8, s: &Self::Splats) -> Masks {
        use core::arch::x86_64::{_mm_cmpeq_epi8, _mm_loadu_si128, _mm_movemask_epi8};
        // SAFETY: the caller guarantees 16 readable bytes at `p`, and SSE2 is
        // in the x86_64 baseline.
        unsafe {
            let v = _mm_loadu_si128(p.cast::<__m128i>());
            let m = |s| _mm_movemask_epi8(_mm_cmpeq_epi8(v, s)) as u32 as u64;
            [m(s[0]), m(s[1]), m(s[2]), m(s[3])]
        }
    }
}

#[cfg(target_arch = "x86_64")]
pub(crate) struct Avx2;

#[cfg(target_arch = "x86_64")]
impl Block for Avx2 {
    const N: usize = 32;
    const SHIFT: u32 = 0;
    type Splats = [__m256i; 4];

    #[inline(always)]
    unsafe fn splats(n: Needles) -> Self::Splats {
        use core::arch::x86_64::_mm256_set1_epi8;
        // SAFETY: the caller guarantees AVX2.
        unsafe {
            [
                _mm256_set1_epi8(n.delimiter as i8),
                _mm256_set1_epi8(super::LF as i8),
                _mm256_set1_epi8(n.quote as i8),
                _mm256_set1_epi8(n.escape as i8),
            ]
        }
    }

    #[inline(always)]
    unsafe fn masks(p: *const u8, s: &Self::Splats) -> Masks {
        use core::arch::x86_64::{_mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_movemask_epi8};
        // SAFETY: the caller guarantees 32 readable bytes at `p` and AVX2.
        unsafe {
            let v = _mm256_loadu_si256(p.cast::<__m256i>());
            let m = |s| _mm256_movemask_epi8(_mm256_cmpeq_epi8(v, s)) as u32 as u64;
            [m(s[0]), m(s[1]), m(s[2]), m(s[3])]
        }
    }
}

/// The length from which one record's last block is loaded in place. `None`
/// on a target where doing so is no faster than `memchr` on a short record.
#[cfg(target_arch = "aarch64")]
pub(crate) const IN_PLACE_FROM: Option<usize> = Some(Neon::N);
#[cfg(not(target_arch = "aarch64"))]
pub(crate) const IN_PLACE_FROM: Option<usize> = None;

/// A search over one buffer that keeps the masks of the block it is in, so
/// the next search in that block compares nothing.
pub(crate) struct Cursor<'a, B: Block> {
    buf: &'a [u8],
    splats: B::Splats,
    /// Where the block the masks describe starts: a multiple of `N`.
    base: usize,
    masks: Masks,
    /// The job's [`Job::ONE_RECORD`].
    one_record: bool,
}

impl<'a, B: Block> Cursor<'a, B> {
    /// # Safety
    /// The CPU has the instructions `B` uses. Each search runs them, so the
    /// cursor stands as the proof.
    #[inline(always)]
    pub(crate) unsafe fn new(buf: &'a [u8], n: Needles, one_record: bool) -> Self {
        let mut c = Cursor {
            buf,
            // SAFETY: the caller guarantees the instructions.
            splats: unsafe { B::splats(n) },
            base: 0,
            masks: [0; 4],
            one_record,
        };
        c.load();
        c
    }

    /// Compare the block at `base`, which is at most the buffer's length.
    ///
    /// A block that runs past the buffer is copied into a zeroed array first,
    /// and its bits past the end are cleared. For one record of at least a
    /// block, the buffer's last `N` bytes are compared instead, and the bits
    /// before `base` are shifted out.
    #[inline(always)]
    fn load(&mut self) {
        let n = self.buf.len() - self.base;
        if n >= B::N {
            // SAFETY: `N` bytes from `base` are in the buffer, and the cursor
            // exists only where the CPU has the instructions.
            self.masks = unsafe { B::masks(self.buf.as_ptr().add(self.base), &self.splats) };
        } else if self.one_record && self.buf.len() >= B::N {
            // SAFETY: the buffer holds `N` bytes before its end, and the
            // cursor exists only where the CPU has the instructions.
            let mut masks =
                unsafe { B::masks(self.buf.as_ptr().add(self.buf.len() - B::N), &self.splats) };
            for m in &mut masks {
                *m >>= (B::N - n) << B::SHIFT;
            }
            self.masks = masks;
        } else {
            let mut tail = [0u8; 32];
            tail[..n].copy_from_slice(&self.buf[self.base..]);
            // SAFETY: `tail` holds 32 bytes, at least `N`, and the cursor
            // exists only where the CPU has the instructions.
            let mut masks = unsafe { B::masks(tail.as_ptr(), &self.splats) };
            let keep = (1u64 << (n << B::SHIFT)) - 1;
            for m in &mut masks {
                *m &= keep;
            }
            self.masks = masks;
        }
    }
}

/// The bits of the bytes in `stops`.
#[inline(always)]
fn pick(masks: &Masks, stops: Stops) -> u64 {
    let mut out = 0;
    for (i, m) in masks.iter().enumerate() {
        if stops & (1 << i) != 0 {
            out |= m;
        }
    }
    out
}

impl<B: Block> Find for Cursor<'_, B> {
    #[inline(always)]
    fn find(&mut self, from: usize, stops: Stops) -> Option<usize> {
        let len = self.buf.len();
        if from >= len {
            return None;
        }
        let start = from - from % B::N;
        if start != self.base {
            self.base = start;
            self.load();
        }
        let mut m = pick(&self.masks, stops) & (u64::MAX << ((from - self.base) << B::SHIFT));
        loop {
            if m != 0 {
                return Some(self.base + (m.trailing_zeros() >> B::SHIFT) as usize);
            }
            self.base += B::N;
            if self.base >= len {
                return None;
            }
            self.load();
            m = pick(&self.masks, stops);
        }
    }
}

/// A scan to run with the search the CPU supports.
pub(crate) trait Job {
    type Out;
    /// Whether the buffer is one record with its last block loaded in place.
    /// The copy costs a short record more than the search saves. A longer
    /// buffer pays for the copy once.
    const ONE_RECORD: bool = false;
    fn run<F: Find>(self, f: F) -> Self::Out;
}

/// Run `job` over `buf` with the widest search the CPU supports.
#[inline]
pub(crate) fn run<J: Job>(buf: &[u8], n: Needles, job: J) -> J::Out {
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON is in the aarch64 baseline.
        job.run(unsafe { Cursor::<Neon>::new(buf, n, J::ONE_RECORD) })
    }
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: the CPU has AVX2.
            unsafe { run_avx2(buf, n, job) }
        } else {
            // SAFETY: SSE2 is in the x86_64 baseline.
            job.run(unsafe { Cursor::<Sse2>::new(buf, n, J::ONE_RECORD) })
        }
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    {
        job.run(super::Memchr::new(buf, n))
    }
}

/// `job` compiled with AVX2, so the block's instructions inline into it.
///
/// # Safety
/// The CPU has AVX2.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn run_avx2<J: Job>(buf: &[u8], n: Needles, job: J) -> J::Out {
    // SAFETY: the caller guarantees AVX2.
    job.run(unsafe { Cursor::<Avx2>::new(buf, n, J::ONE_RECORD) })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Every search this CPU has over `buf`, named.
    pub(crate) fn searches<'a>(
        buf: &'a [u8],
        n: Needles,
    ) -> Vec<(&'static str, Box<dyn Find + 'a>)> {
        let mut out: Vec<(&'static str, Box<dyn Find + 'a>)> =
            vec![("memchr", Box::new(super::super::Memchr::new(buf, n)))];
        #[cfg(target_arch = "aarch64")]
        for (path, one_record) in [("neon", false), ("neon, one record", true)] {
            // SAFETY: NEON is in the aarch64 baseline.
            let cursor = unsafe { Cursor::<Neon>::new(buf, n, one_record) };
            out.push((path, Box::new(cursor)));
        }
        #[cfg(target_arch = "x86_64")]
        {
            for (path, one_record) in [("sse2", false), ("sse2, one record", true)] {
                // SAFETY: SSE2 is in the x86_64 baseline.
                let cursor = unsafe { Cursor::<Sse2>::new(buf, n, one_record) };
                out.push((path, Box::new(cursor)));
            }
            let avx2 = std::arch::is_x86_feature_detected!("avx2");
            // Without this, Miri would skip the AVX2 search and still pass.
            assert!(
                avx2 || !cfg!(miri),
                "AVX2 is off: Miri needs `-C target-feature=+avx2` in RUSTFLAGS, \
                 and CARGO_ENCODED_RUSTFLAGS overrides that variable"
            );
            if avx2 {
                for (path, one_record) in [("avx2", false), ("avx2, one record", true)] {
                    // SAFETY: the CPU has AVX2.
                    let cursor = unsafe { Cursor::<Avx2>::new(buf, n, one_record) };
                    out.push((path, Box::new(cursor)));
                }
            }
        }
        out
    }

    const N: Needles = Needles {
        delimiter: b',',
        quote: b'"',
        escape: b'\\',
    };

    /// The first byte in `stops` at or after each index, to one past the end.
    fn first_stops(buf: &[u8], stops: Stops) -> Vec<Option<usize>> {
        let bytes = [N.delimiter, super::super::LF, N.quote, N.escape];
        let mut firsts = vec![None; buf.len() + 2];
        let mut next = None;
        for (i, b) in buf.iter().enumerate().rev() {
            if (0..4).any(|k| stops & (1 << k) != 0 && *b == bytes[k]) {
                next = Some(i);
            }
            firsts[i] = next;
        }
        firsts
    }

    /// A buffer longer than two AVX2 blocks, with each structural byte at a
    /// block edge and inside a block, so every load path runs: a whole
    /// block, a tail copied into the array, a tail loaded in place, and none
    /// past the end.
    fn buffer(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| match i % 23 {
                // A NUL is no needle, so a search that pads its needles
                // with zeros stops where it should not.
                3 => 0,
                0 => b',',
                7 => b'\n',
                15 => b'"',
                16 => b'\\',
                _ => b'a',
            })
            .collect()
    }

    #[test]
    fn a_search_finds_the_first_stop_from_any_index() {
        // Miri is slow, and these two sets load every block.
        let sets = (1..16)
            .filter(|s: &Stops| s.count_ones() <= 3)
            .filter(|s| !cfg!(miri) || [1, 0b1110].contains(s));
        for len in [0, 1, 15, 16, 17, 31, 32, 33, 70] {
            let buf = buffer(len);
            let mut searches = searches(&buf, N);
            for stops in sets.clone() {
                for (from, want) in first_stops(&buf, stops).into_iter().enumerate() {
                    for (path, f) in &mut searches {
                        assert_eq!(
                            f.find(from, stops),
                            want,
                            "{path}: len {len}, from {from}, stops {stops:#06b}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_search_may_go_back_to_an_earlier_block() {
        let buf = buffer(70);
        for (path, f) in &mut searches(&buf, N) {
            assert_eq!(f.find(60, 1), first_stops(&buf, 1)[60], "{path}");
            assert_eq!(f.find(3, 2), Some(7), "{path}");
            assert_eq!(f.find(68, 4), None, "{path}");
            assert_eq!(f.find(0, 1), Some(0), "{path}");
        }
    }

    #[test]
    fn bytes_past_the_end_never_match() {
        // A NUL delimiter would match the zeroed array past a short tail.
        let n = Needles { delimiter: 0, ..N };
        let buf = b"abc";
        for (path, f) in &mut searches(buf, n) {
            assert_eq!(f.find(0, 1), None, "{path}");
        }
    }
}
