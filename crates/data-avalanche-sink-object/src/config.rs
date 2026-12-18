//! What the object-store sink is built from (config §9.4.4). The runtime fills it from the
//! resolved config.

use std::io::Write;
use std::str::FromStr;

use data_avalanche_codec::Encoding;

/// How a file of a text encoding is compressed (`sink.object_store.compression`, D-M19e.6).
/// Parquet compresses inside (zstd); Avro is written as it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Compression {
    #[default]
    None,
    Gzip,
    Zstd,
}

impl Compression {
    /// The suffix a compressed file's name gets after its encoding's extension (`gz`, `zst`).
    pub fn suffix(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Gzip => Some("gz"),
            Self::Zstd => Some("zst"),
        }
    }

    /// `bytes` compressed (gzip at its default level, zstd at level 3).
    ///
    /// # Errors
    /// The compressor failed (it writes to memory, so only on a broken stream).
    pub fn apply(self, bytes: Vec<u8>) -> std::io::Result<Vec<u8>> {
        match self {
            Self::None => Ok(bytes),
            Self::Gzip => {
                let mut e =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                e.write_all(&bytes)?;
                e.finish()
            }
            Self::Zstd => zstd::encode_all(bytes.as_slice(), 3),
        }
    }
}

/// A name that isn't a [`Compression`]'s.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown compression {0:?}: expected none, gzip or zstd")]
pub struct UnknownCompression(pub String);

impl FromStr for Compression {
    type Err = UnknownCompression;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "none" => Ok(Self::None),
            "gzip" => Ok(Self::Gzip),
            "zstd" => Ok(Self::Zstd),
            other => Err(UnknownCompression(other.to_owned())),
        }
    }
}

/// The pipeline's object-store sink: its tables under `prefix` in the store it is given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectSinkConfig {
    pub pipeline_id: String,
    /// `sink.prefix`: every key is under it (config §10).
    pub prefix: String,
    pub encoding: Encoding,
    /// Config V-143 allows it only with a text encoding.
    pub compression: Compression,
    /// The tables' root as an operator reads it (`s3://lake/orders/`), for the table's page.
    pub location: String,
}
