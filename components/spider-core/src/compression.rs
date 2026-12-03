//! Helpers for compressing and decompressing binary data.

use std::io::Read;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("failed to compress zstd bytes: {0}")]
    ZstdCompression(std::io::Error),

    #[error("failed to decompress zstd bytes: {0}")]
    ZstdDecompression(std::io::Error),

    #[error("zstd bytes decompress to more than {max_size} bytes")]
    ZstdDecompressedTooLarge { max_size: u64 },
}

/// Encodes bytes with zstd.
///
/// # Errors
///
/// ## Forwarded from calls
///
/// * [`zstd::stream::encode_all`]'s errors, as [`Error::ZstdCompression`].
pub fn encode_zstd_bytes(raw: &[u8]) -> Result<Vec<u8>, Error> {
    const ZSTD_LEVEL: i32 = 0;
    zstd::stream::encode_all(raw, ZSTD_LEVEL).map_err(Error::ZstdCompression)
}

/// Decodes zstd-compressed bytes.
///
/// # Errors
///
/// ## Forwarded from calls
///
/// * [`zstd::stream::decode_all`]'s errors, as [`Error::ZstdDecompression`].
pub fn decode_zstd_bytes(compressed: &[u8]) -> Result<Vec<u8>, Error> {
    zstd::stream::decode_all(compressed).map_err(Error::ZstdDecompression)
}

/// Decodes zstd-compressed bytes that decompress to at most `max_size` bytes, without decompressing
/// more than one byte past `max_size`.
///
/// # Returns
///
/// The decompressed bytes on success.
///
/// # Errors
///
/// ## Returned directly
///
/// * [`Error::ZstdDecompressedTooLarge`] if the bytes decompress to more than `max_size` bytes.
///
/// ## Forwarded from calls
///
/// * [`zstd::stream::read::Decoder::new`]'s errors, as [`Error::ZstdDecompression`].
/// * [`std::io::Read::read_to_end`]'s errors, as [`Error::ZstdDecompression`].
///
/// # Panics
///
/// Panics if the number of decompressed bytes doesn't fit in `u64`.
pub fn decode_bounded_zstd_bytes(compressed: &[u8], max_size: u64) -> Result<Vec<u8>, Error> {
    let decoder = zstd::stream::read::Decoder::new(compressed).map_err(Error::ZstdDecompression)?;
    let mut decompressed = Vec::new();
    decoder
        .take(max_size.saturating_add(1))
        .read_to_end(&mut decompressed)
        .map_err(Error::ZstdDecompression)?;
    if u64::try_from(decompressed.len()).expect("`usize` should fit in `u64`") > max_size {
        return Err(Error::ZstdDecompressedTooLarge { max_size });
    }
    Ok(decompressed)
}

#[cfg(test)]
mod tests {
    use super::Error;
    use super::decode_bounded_zstd_bytes;
    use super::decode_zstd_bytes;
    use super::encode_zstd_bytes;

    #[test]
    fn zstd_bytes_round_trip() {
        let raw = vec![42u8; 4096];

        let compressed = encode_zstd_bytes(&raw).expect("zstd compression should succeed");
        assert!(
            compressed.len() < raw.len(),
            "zstd payload should be smaller for repeated bytes"
        );

        let decoded = decode_zstd_bytes(&compressed).expect("zstd decompression should succeed");

        assert_eq!(decoded, raw);
    }

    #[test]
    fn invalid_zstd_bytes_are_rejected() {
        let error = decode_zstd_bytes(b"not a zstd payload")
            .expect_err("invalid zstd payload should fail to decompress");

        assert!(error.to_string().contains("zstd"));
    }

    #[test]
    fn zstd_bytes_decompressing_to_more_than_the_max_size_are_rejected() -> anyhow::Result<()> {
        const RAW_SIZE: u64 = 4096;

        let compressed = encode_zstd_bytes(&vec![42u8; usize::try_from(RAW_SIZE)?])?;
        for max_size in [RAW_SIZE, RAW_SIZE + 1] {
            assert_eq!(
                decode_bounded_zstd_bytes(&compressed, max_size)?,
                decode_zstd_bytes(&compressed)?
            );
        }

        let result = decode_bounded_zstd_bytes(&compressed, RAW_SIZE - 1);
        assert!(
            matches!(
                result,
                Err(Error::ZstdDecompressedTooLarge { max_size }) if max_size == RAW_SIZE - 1
            ),
            "bytes one byte over the max size gave {result:?}"
        );
        Ok(())
    }
}
