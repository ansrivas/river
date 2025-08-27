use std::simd::{u8x32, Simd};

/// SIMD-accelerated packet processing where available
pub struct SimdProcessor {
    _marker: std::marker::PhantomData<()>,
}

impl SimdProcessor {
    pub fn new() -> Self {
        Self {
            _marker: std::marker::PhantomData,
        }
    }

    /// Fast memory comparison for packet headers using SIMD when available
    #[cfg(target_feature = "avx2")]
    pub fn fast_memcmp(a: &[u8], b: &[u8]) -> bool {
        if a.len() != b.len() {
            return false;
        }

        // Use SIMD for chunks of 32 bytes
        let chunks_a = a.chunks_exact(32);
        let chunks_b = b.chunks_exact(32);
        let remainder_a = chunks_a.remainder();
        let remainder_b = chunks_b.remainder();

        for (chunk_a, chunk_b) in chunks_a.zip(chunks_b) {
            let simd_a = u8x32::from_slice(chunk_a);
            let simd_b = u8x32::from_slice(chunk_b);
            if simd_a != simd_b {
                return false;
            }
        }

        // Handle remainder with regular comparison
        remainder_a == remainder_b
    }

    /// Fallback for systems without SIMD support
    #[cfg(not(target_feature = "avx2"))]
    pub fn fast_memcmp(a: &[u8], b: &[u8]) -> bool {
        a == b
    }

    /// Accelerated checksum calculation
    pub fn calculate_checksum(data: &[u8]) -> u32 {
        data.chunks(4)
            .map(|chunk| {
                let mut bytes = [0u8; 4];
                bytes[..chunk.len()].copy_from_slice(chunk);
                u32::from_le_bytes(bytes)
            })
            .fold(0, |acc, x| acc.wrapping_add(x))
    }
}

impl Default for SimdProcessor {
    fn default() -> Self {
        Self::new()
    }
}
