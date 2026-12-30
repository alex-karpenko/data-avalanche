//! A table's topic under the Kafka sink's template: the sink writes it, and the source tells its
//! own pipeline's by it.

use data_avalanche_core::TableRef;

/// `sink.kafka.topic` for `table`: `{prefix}`, `{schema}` and `{table}` filled in, in one pass (a
/// name that has a placeholder's text isn't filled again). Not checked to be a topic's name.
pub fn table_topic(template: &str, prefix: &str, table: &TableRef) -> String {
    let mut name = String::with_capacity(template.len() + 32);
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        name.push_str(&rest[..open]);
        let tail = &rest[open..];
        let (value, len) = match tail {
            t if t.starts_with("{prefix}") => (prefix, "{prefix}".len()),
            t if t.starts_with("{schema}") => (table.schema.as_str(), "{schema}".len()),
            t if t.starts_with("{table}") => (table.name.as_str(), "{table}".len()),
            _ => ("{", 1),
        };
        name.push_str(value);
        rest = &tail[len..];
    }
    name.push_str(rest);
    name
}
