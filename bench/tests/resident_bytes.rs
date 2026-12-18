//! [`spate_bench::rusage::resident_bytes`] against memory this test touches.
//!
//! A test binary of its own, because the figure is process-wide: a sibling
//! test's allocations would move it.

use spate_bench::rusage::resident_bytes;

const SIZE: usize = 64 << 20;
const MIB: u64 = 1 << 20;

#[test]
fn touching_reserved_memory_raises_the_resident_set_by_its_size() {
    // Reserved before the first reading and touched after it. The reservation
    // grows the virtual size and leaves the resident set alone, so a reader of
    // the wrong figure sees no growth.
    let mut buffer: Vec<u8> = Vec::with_capacity(SIZE);
    let before = resident_bytes().expect("this platform reports a resident set");

    // A distinct value on each page, so no page is shared or compressed away.
    for (index, page) in buffer.spare_capacity_mut().chunks_mut(4096).enumerate() {
        for (slot, byte) in page.iter_mut().zip((index as u64).to_le_bytes()) {
            slot.write(byte);
        }
    }
    std::hint::black_box(&buffer);
    let touched = resident_bytes().expect("readable");

    // 64 MiB touched must move the figure by about 64 MiB. A reading in KiB or
    // in pages lands orders of magnitude away.
    let grew = touched.saturating_sub(before);
    assert!(
        (48 * MIB..=80 * MIB).contains(&grew),
        "touching 64 MiB grew the resident set by {grew} bytes, from {before}"
    );

    drop(std::hint::black_box(buffer));
    // Linux returns a freed large block to the kernel at once, so a reader of
    // the current figure falls back where a reader of the peak would not.
    #[cfg(target_os = "linux")]
    {
        let freed = resident_bytes().expect("readable");
        assert!(
            freed < before + 16 * MIB,
            "freeing 64 MiB left the resident set at {freed} bytes, from {before}"
        );
    }
}
