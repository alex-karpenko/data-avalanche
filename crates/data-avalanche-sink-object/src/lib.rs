//! The object-store sink (`sink.type: object_store`, Data-Flow Phase 4, DA-SINK-18): a changelog
//! pipeline's change events as files in a Hive layout, `<prefix>/<schema>/<table>/dt=<day>/`,
//! written by `data-avalanche-codec`. Each table's marker document
//! (`<table>/_data_avalanche/marker`) holds its position, its schema and the files an append is
//! about to write; a compare-and-swap of it is each append's commit point (D-M19e.3, probe O1).

mod config;
mod layout;
mod marker;
mod sink;
#[cfg(test)]
mod tests;

pub use config::{Compression, ObjectSinkConfig, UnknownCompression};
pub use layout::{MARKER_DIR, data_key, marker_key, table_dir};
pub use marker::{MARKER_VERSION, MarkerDoc, Pending, PinDoc, StepDoc};
pub use sink::{APPEND_ATTEMPTS, ObjectSink};
