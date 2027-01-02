//! Where a table's files and marker live, relative to `sink.prefix` (config §10, D-M19e.4).

use data_avalanche_codec::Encoding;
use data_avalanche_core::{TableRef, date_text};
use data_avalanche_storage::table_root;

use crate::Compression;

/// The directory of a table's marker, beside its `dt=` directories. Readers skip a directory
/// whose name starts with `_` (Spark, Hive), and the marker has no extension, so no file glob of
/// an encoding matches it.
pub const MARKER_DIR: &str = "_data_avalanche";

/// `<schema>/<table>`: the table's root under the prefix, each name through the storage crate's
/// escape (`~XX`), as every sink's (`table_root`).
pub fn table_dir(table: &TableRef) -> String {
    table_root("", "", &table.schema, &table.name).root
}

/// `<schema>/<table>/_data_avalanche/marker`.
pub fn marker_key(table: &TableRef) -> String {
    format!("{}/{MARKER_DIR}/marker", table_dir(table))
}

/// `<schema>/<table>/dt=<YYYY-MM-DD>/part-<sequence, 20 digits>-e<owner epoch, 10 digits>.<ext>`,
/// plus `.gz` or `.zst` when compressed: an append's file for one UTC day. The sequence orders a
/// table's files by append; the epoch keeps a zombie's file from replacing the new owner's
/// (probe O1).
///
/// Two attempts of one epoch at one sequence get the same names: a retry overwrites the earlier
/// attempt's file. That is harmless because a retry re-sends the identical log, as the writer's
/// retry loop does. A worker started again under the same lease may send a longer log for the
/// same sequence, so each worker of a lease term writes under an epoch of its own: the controller
/// raises it (DA-SINK-28).
pub fn data_key(
    table: &TableRef,
    day: i64,
    sequence: u64,
    epoch: u64,
    encoding: Encoding,
    compression: Compression,
) -> String {
    let suffix = compression
        .suffix()
        .map(|s| format!(".{s}"))
        .unwrap_or_default();
    format!(
        "{}/dt={}/part-{sequence:020}-e{epoch:010}.{}{suffix}",
        table_dir(table),
        date_text(day),
        encoding.extension()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_follow_the_hive_layout() {
        let t = TableRef::new("public", "orders");
        assert_eq!(marker_key(&t), "public/orders/_data_avalanche/marker");
        assert_eq!(
            data_key(&t, 19_699, 7, 3, Encoding::Jsonl, Compression::Gzip),
            "public/orders/dt=2023-12-08/part-00000000000000000007-e0000000003.jsonl.gz"
        );
        assert_eq!(
            data_key(&t, 0, 1, 1, Encoding::Jsona, Compression::None),
            "public/orders/dt=1970-01-01/part-00000000000000000001-e0000000001.json"
        );
        // Names are escaped as every sink's table root: `/` and `~` become `~XX`.
        let odd = TableRef::new("a/b", "c~d");
        assert_eq!(marker_key(&odd), "a~2Fb/c~7Ed/_data_avalanche/marker");
    }
}
