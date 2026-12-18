use std::fmt;
use std::str::FromStr;

use thiserror::Error;

/// A file encoding of the row envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Encoding {
    /// One JSON object per event, each on its own line (`\n`-terminated).
    Jsonl,
    /// One JSON array of the events' objects.
    Jsona,
    /// A CBOR sequence (RFC 8742): one map per event.
    Cbor,
    /// An Avro object container file.
    Avro,
    /// A Parquet file (zstd).
    Parquet,
    /// CSV (RFC 4180) with a header row.
    Csv,
}

impl Encoding {
    pub const ALL: [Encoding; 6] = [
        Self::Jsonl,
        Self::Jsona,
        Self::Cbor,
        Self::Avro,
        Self::Parquet,
        Self::Csv,
    ];

    /// The encoding's name, as configuration spells it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Jsonl => "jsonl",
            Self::Jsona => "jsona",
            Self::Cbor => "cbor",
            Self::Avro => "avro",
            Self::Parquet => "parquet",
            Self::Csv => "csv",
        }
    }

    /// The file-name extension of a file in the encoding (without the dot).
    pub fn extension(self) -> &'static str {
        match self {
            Self::Jsona => "json",
            other => other.name(),
        }
    }
}

impl fmt::Display for Encoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A name that isn't an [`Encoding`]'s.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unknown encoding {0:?}: expected one of {names}", names = names())]
pub struct UnknownEncoding(pub String);

/// Every encoding's name, `, `-separated.
fn names() -> String {
    Encoding::ALL.map(Encoding::name).join(", ")
}

impl FromStr for Encoding {
    type Err = UnknownEncoding;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|e| e.name() == s)
            .ok_or_else(|| UnknownEncoding(s.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_encoding_has_a_name_and_an_extension() {
        let named: Vec<(&str, &str)> = Encoding::ALL
            .iter()
            .map(|e| (e.name(), e.extension()))
            .collect();
        assert_eq!(
            named,
            [
                ("jsonl", "jsonl"),
                ("jsona", "json"),
                ("cbor", "cbor"),
                ("avro", "avro"),
                ("parquet", "parquet"),
                ("csv", "csv"),
            ]
        );
        for e in Encoding::ALL {
            assert_eq!(e.name().parse::<Encoding>(), Ok(e));
            assert_eq!(e.to_string(), e.name());
        }
        assert_eq!(
            "json".parse::<Encoding>().unwrap_err().to_string(),
            "unknown encoding \"json\": expected one of jsonl, jsona, cbor, avro, parquet, csv"
        );
    }
}
