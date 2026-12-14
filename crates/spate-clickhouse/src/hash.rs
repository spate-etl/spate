//! The hash functions a `Distributed` table's sharding expression can name,
//! computed as ClickHouse computes them.
//!
//! `xxHash64` is XXH64 with seed 0 from `twox-hash`. `intHash64` is the
//! integer mixer from ClickHouse's `src/Common/HashTable/Hash.h`, after the
//! seed `FunctionsHashing.h` XORs in. `cityHash64` is CityHash v1.0.2, the
//! version ClickHouse vendors and never upgrades because its output is part of
//! every table sharded by it. No crate in the dependency graph exports the
//! 64-bit function of that version, so it is ported below.
//
// The CityHash port follows Google's `city.cc` and `city.h` of CityHash
// v1.0.2, as vendored at `contrib/cityhash102` in ClickHouse, under this
// notice:
//
// Copyright (c) 2011 Google, Inc.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.
//
// CityHash, by Geoff Pike and Jyrki Alakuijala

use twox_hash::XxHash64;

/// `xxHash64` of one argument's bytes.
#[inline]
pub(crate) fn xx_hash64(bytes: &[u8]) -> u64 {
    XxHash64::oneshot(0, bytes)
}

/// The seed ClickHouse XORs into an integer before `intHash64` mixes it.
const INT_HASH64_SEED: u64 = 0x4CF2_D2BA_AE6D_A887;

/// ClickHouse's `intHash64(x)` for `x` already widened to 64 bits, which is
/// also what `cityHash64` computes for an integer of at most 8 bytes.
#[inline]
pub(crate) fn int_hash64(x: u64) -> u64 {
    let mut x = x ^ INT_HASH64_SEED;
    x ^= x >> 33;
    x = x.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
    x ^= x >> 33;
    x = x.wrapping_mul(0xC4CE_B9FE_1A85_EC53);
    x ^= x >> 33;
    x
}

/// CityHash v1.0.2's `Hash128to64(uint128(low, high))`, which also folds the
/// arguments of a multi-argument `xxHash64` or `cityHash64` call.
#[inline]
pub(crate) fn hash128_to_64(low: u64, high: u64) -> u64 {
    const K_MUL: u64 = 0x9DDF_EA08_EB38_2D69;
    let mut a = (low ^ high).wrapping_mul(K_MUL);
    a ^= a >> 47;
    let mut b = (high ^ a).wrapping_mul(K_MUL);
    b ^= b >> 47;
    b.wrapping_mul(K_MUL)
}

const K0: u64 = 0xC3A5_C85C_97CB_3127;
const K1: u64 = 0xB492_B66F_BE98_F273;
const K2: u64 = 0x9AE1_6A3B_2F90_404F;
const K3: u64 = 0xC949_D7C7_509E_6557;

#[inline]
fn fetch64(s: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(s[at..at + 8].try_into().expect("eight bytes"))
}

#[inline]
fn fetch32(s: &[u8], at: usize) -> u64 {
    u64::from(u32::from_le_bytes(
        s[at..at + 4].try_into().expect("four bytes"),
    ))
}

#[inline]
fn shift_mix(v: u64) -> u64 {
    v ^ (v >> 47)
}

#[inline]
fn hash_len16(u: u64, v: u64) -> u64 {
    hash128_to_64(u, v)
}

// `as u32` and `as u64` below are the C++ source's own truncations and
// widenings of `size_t` and `uint8`.
#[allow(clippy::cast_possible_truncation)]
fn hash_len0_to16(s: &[u8]) -> u64 {
    let len = s.len();
    if len > 8 {
        let a = fetch64(s, 0);
        let b = fetch64(s, len - 8);
        // `RotateByAtLeast1(b + len, len)`: len is 9..=16 here, never 0.
        return hash_len16(a, b.wrapping_add(len as u64).rotate_right(len as u32)) ^ b;
    }
    if len >= 4 {
        let a = fetch32(s, 0);
        return hash_len16((len as u64).wrapping_add(a << 3), fetch32(s, len - 4));
    }
    if len > 0 {
        let a = u32::from(s[0]);
        let b = u32::from(s[len >> 1]);
        let c = u32::from(s[len - 1]);
        let y = a.wrapping_add(b << 8);
        let z = (len as u32).wrapping_add(c << 2);
        return shift_mix(u64::from(y).wrapping_mul(K2) ^ u64::from(z).wrapping_mul(K3))
            .wrapping_mul(K2);
    }
    K2
}

fn hash_len17_to32(s: &[u8]) -> u64 {
    let len = s.len();
    let a = fetch64(s, 0).wrapping_mul(K1);
    let b = fetch64(s, 8);
    let c = fetch64(s, len - 8).wrapping_mul(K2);
    let d = fetch64(s, len - 16).wrapping_mul(K0);
    hash_len16(
        a.wrapping_sub(b)
            .rotate_right(43)
            .wrapping_add(c.rotate_right(30))
            .wrapping_add(d),
        a.wrapping_add((b ^ K3).rotate_right(20))
            .wrapping_sub(c)
            .wrapping_add(len as u64),
    )
}

fn weak_hash_len32_with_seeds(s: &[u8], at: usize, a: u64, b: u64) -> (u64, u64) {
    let (w, x, y, z) = (
        fetch64(s, at),
        fetch64(s, at + 8),
        fetch64(s, at + 16),
        fetch64(s, at + 24),
    );
    let mut a = a.wrapping_add(w);
    let mut b = b.wrapping_add(a).wrapping_add(z).rotate_right(21);
    let c = a;
    a = a.wrapping_add(x).wrapping_add(y);
    b = b.wrapping_add(a.rotate_right(44));
    (a.wrapping_add(z), b.wrapping_add(c))
}

fn hash_len33_to64(s: &[u8]) -> u64 {
    let len = s.len();
    let mut z = fetch64(s, 24);
    let mut a = fetch64(s, 0).wrapping_add(
        (len as u64)
            .wrapping_add(fetch64(s, len - 16))
            .wrapping_mul(K0),
    );
    let mut b = a.wrapping_add(z).rotate_right(52);
    let mut c = a.rotate_right(37);
    a = a.wrapping_add(fetch64(s, 8));
    c = c.wrapping_add(a.rotate_right(7));
    a = a.wrapping_add(fetch64(s, 16));
    let vf = a.wrapping_add(z);
    let vs = b.wrapping_add(a.rotate_right(31)).wrapping_add(c);
    a = fetch64(s, 16).wrapping_add(fetch64(s, len - 32));
    z = fetch64(s, len - 8);
    b = a.wrapping_add(z).rotate_right(52);
    c = a.rotate_right(37);
    a = a.wrapping_add(fetch64(s, len - 24));
    c = c.wrapping_add(a.rotate_right(7));
    a = a.wrapping_add(fetch64(s, len - 16));
    let wf = a.wrapping_add(z);
    let ws = b.wrapping_add(a.rotate_right(31)).wrapping_add(c);
    let r = shift_mix(
        vf.wrapping_add(ws)
            .wrapping_mul(K2)
            .wrapping_add(wf.wrapping_add(vs).wrapping_mul(K0)),
    );
    shift_mix(r.wrapping_mul(K0).wrapping_add(vs)).wrapping_mul(K2)
}

/// CityHash v1.0.2's `CityHash64` over `s`.
pub(crate) fn city_hash64(s: &[u8]) -> u64 {
    let len = s.len();
    if len <= 16 {
        return hash_len0_to16(s);
    }
    if len <= 32 {
        return hash_len17_to32(s);
    }
    if len <= 64 {
        return hash_len33_to64(s);
    }

    // Over 64 bytes: hash the end first, then keep 56 bytes of state while
    // walking 64-byte chunks from the start.
    let mut x = fetch64(s, 0);
    let mut y = fetch64(s, len - 16) ^ K1;
    let mut z = fetch64(s, len - 56) ^ K0;
    let mut v = weak_hash_len32_with_seeds(s, len - 64, len as u64, y);
    let mut w = weak_hash_len32_with_seeds(s, len - 32, (len as u64).wrapping_mul(K1), K0);
    z = z.wrapping_add(shift_mix(v.1).wrapping_mul(K1));
    x = z.wrapping_add(x).rotate_right(39).wrapping_mul(K1);
    y = y.rotate_right(33).wrapping_mul(K1);

    // The length rounded down to a multiple of 64, walked in 64-byte chunks.
    let mut remaining = (len - 1) & !63;
    let mut at = 0;
    loop {
        x = x
            .wrapping_add(y)
            .wrapping_add(v.0)
            .wrapping_add(fetch64(s, at + 16))
            .rotate_right(37)
            .wrapping_mul(K1);
        y = y
            .wrapping_add(v.1)
            .wrapping_add(fetch64(s, at + 48))
            .rotate_right(42)
            .wrapping_mul(K1);
        x ^= w.1;
        y ^= v.0;
        z = (z ^ w.0).rotate_right(33);
        v = weak_hash_len32_with_seeds(s, at, v.1.wrapping_mul(K1), x.wrapping_add(w.0));
        w = weak_hash_len32_with_seeds(s, at + 32, z.wrapping_add(w.1), y);
        std::mem::swap(&mut z, &mut x);
        at += 64;
        remaining -= 64;
        if remaining == 0 {
            break;
        }
    }
    hash_len16(
        hash_len16(v.0, w.0)
            .wrapping_add(shift_mix(y).wrapping_mul(K1))
            .wrapping_add(z),
        hash_len16(v.1, w.1).wrapping_add(x),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The data `city-test.cc` hashes: a byte stream from two coupled
    /// generators, as Google's CityHash v1.0.2 test builds it.
    fn city_test_data() -> Vec<u8> {
        let mut out = vec![0u8; 300 * 300];
        let mut a = 9u64;
        let mut b = 777u64;
        for (i, byte) in out.iter_mut().enumerate() {
            a = (a ^ (a >> 41)).wrapping_mul(K0).wrapping_add(b);
            b = (b ^ (b >> 41)).wrapping_mul(K0).wrapping_add(i as u64);
            *byte = (b >> 37) as u8;
        }
        out
    }

    /// `CityHash64` of `data[i * i..i * i + i]` for these `i`: the first
    /// column of the expected table in Google's CityHash v1.0.2 `city-test.cc`
    /// (MIT), as carried in the `cityhash-rs` 1.0.1 crate's `src/test_102.rs`.
    /// The lengths reach every branch: 0, 1 to 3, 4 to 8, 9 to 16, 17 to 32,
    /// 33 to 64, and over 64 with one and with several 64-byte chunks.
    const CITY_HASH64_VECTORS: [(usize, u64); 25] = [
        (0, 0x9ae1_6a3b_2f90_404f),
        (1, 0x75e9_dee2_8ded_761d),
        (2, 0x75de_892f_dc5b_a914),
        (3, 0x69cf_e9fc_a1cc_683a),
        (4, 0x675b_04c5_82a3_4966),
        (7, 0x4666_3908_b416_9b95),
        (8, 0xf214_b86c_ffea_b596),
        (9, 0xeba6_7044_1d1a_4f7d),
        (15, 0xe1dd_0104_87d2_d647),
        (16, 0x2994_f924_5194_a7e2),
        (17, 0x32e2_ed6f_a03e_5b22),
        (24, 0xc0a8_6ed8_3908_560b),
        (31, 0x061d_9522_5bc2_293e),
        (32, 0x8124_7c01_ab6a_9cc1),
        (33, 0xc17f_3ebd_3257_cb8b),
        (48, 0x33c0_128e_6212_2440),
        (63, 0x91c8_9971_b3c2_0a8a),
        (64, 0x1646_8c55_a1b3_f2b4),
        (65, 0x8015_f298_161f_861e),
        (100, 0x1e0e_e26b_7044_741b),
        (127, 0x83b0_cdb3_c934_c679),
        (128, 0xf174_1614_97c5_fa97),
        (129, 0xd726_2cb2_f275_5e70),
        (200, 0xbfb4_0261_b25b_0146),
        (298, 0x66f6_1369_8d22_63a7),
    ];

    #[test]
    fn city_hash64_matches_the_v102_reference_vectors() {
        let data = city_test_data();
        for (i, expected) in CITY_HASH64_VECTORS {
            let input = &data[i * i..i * i + i];
            assert_eq!(city_hash64(input), expected, "length {i}");
        }
    }

    // The expected values below are `hex(...)` of the named calls on a
    // ClickHouse 26.8 server. The container suite pins each hash form against
    // every lane's server.

    #[test]
    fn int_hash64_matches_the_server() {
        // `intHash64(toUInt64(0))`, and `intHash64(toInt64(-1))`, which widens
        // by sign extension.
        assert_eq!(int_hash64(0), 0x4213_1EDE_3A74_3632);
        assert_eq!(int_hash64(u64::MAX), 0xCA9F_325F_D94A_732F);
        // `cityHash64(toUInt64(42))`, and `cityHash64(toInt8(-1))`, which
        // widens by zero extension.
        assert_eq!(int_hash64(42), 0x9F75_ED4A_ED1F_2899);
        assert_eq!(int_hash64(0xFF), 0x6FC9_27D9_1CC5_5E67);
    }

    #[test]
    fn several_arguments_fold_left_to_right_as_the_server_does() {
        // `cityHash64('abc')`.
        assert_eq!(city_hash64(b"abc"), 0x3A91_2F48_3A4E_CE31);
        // `cityHash64('abc', toUInt32(7))`: the string's hash is the low half.
        assert_eq!(
            hash128_to_64(city_hash64(b"abc"), int_hash64(7)),
            0x1787_5D21_08E5_F55C
        );
        // `xxHash64('abc', toUInt32(7))`.
        assert_eq!(
            hash128_to_64(xx_hash64(b"abc"), xx_hash64(&7u32.to_le_bytes())),
            0xAB9D_2C2B_5A1B_A1BF
        );
    }

    #[test]
    fn xx_hash64_matches_the_server() {
        // `xxHash64('')` and `xxHash64('abc')`.
        assert_eq!(xx_hash64(b""), 0xEF46_DB37_51D8_E999);
        assert_eq!(xx_hash64(b"abc"), 0x44BC_2CF5_AD77_0999);
        // `xxHash64(toUInt64(42))` and `xxHash64(toUInt32(42))`.
        assert_eq!(xx_hash64(&42u64.to_le_bytes()), 0xB556_806F_B6D1_4353);
        assert_eq!(xx_hash64(&42u32.to_le_bytes()), 0xD756_D7B6_2FC5_0BF1);
    }
}
