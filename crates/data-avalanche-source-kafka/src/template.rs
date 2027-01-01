//! `source.kafka.topic`: which topics are the pipeline's tables (config V-164).

use data_avalanche_core::TableRef;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Text(String),
    Schema,
    Table,
}

/// A topic template, `{prefix}` filled in: `{schema}` and `{table}` each once (V-164).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicTemplate {
    parts: Vec<Part>,
}

impl TopicTemplate {
    /// `template` with `{prefix}` replaced by `prefix` (`""` when `None`).
    pub fn new(template: &str, prefix: Option<&str>) -> Self {
        let filled = template.replace("{prefix}", prefix.unwrap_or_default());
        let mut parts = Vec::new();
        let mut rest = filled.as_str();
        while !rest.is_empty() {
            let next = [("{schema}", Part::Schema), ("{table}", Part::Table)]
                .into_iter()
                .filter_map(|(p, part)| rest.find(p).map(|i| (i, p.len(), part)))
                .min_by_key(|(i, _, _)| *i);
            match next {
                Some((i, len, part)) => {
                    if i > 0 {
                        parts.push(Part::Text(rest[..i].to_owned()));
                    }
                    parts.push(part);
                    rest = &rest[i + len..];
                }
                None => {
                    parts.push(Part::Text(rest.to_owned()));
                    rest = "";
                }
            }
        }
        Self { parts }
    }

    /// The template as text, `{prefix}` filled and `{schema}` and `{table}` kept.
    pub fn text(&self) -> String {
        self.parts
            .iter()
            .map(|p| match p {
                Part::Text(t) => t.as_str(),
                Part::Schema => "{schema}",
                Part::Table => "{table}",
            })
            .collect()
    }

    /// The topic of `table`.
    pub fn topic(&self, table: &TableRef) -> String {
        self.parts
            .iter()
            .map(|p| match p {
                Part::Text(t) => t.as_str(),
                Part::Schema => table.schema.as_str(),
                Part::Table => table.name.as_str(),
            })
            .collect()
    }

    /// Every table whose topic is `topic`: none when it doesn't fill the template, more than one
    /// when it fills it more than one way (`shop.a.b.c` under `shop.{schema}.{table}`).
    pub fn tables(&self, topic: &str) -> Vec<TableRef> {
        let mut out = Vec::new();
        fill(&self.parts, topic, None, None, &mut out);
        out
    }
}

fn fill(
    parts: &[Part],
    rest: &str,
    schema: Option<&str>,
    table: Option<&str>,
    out: &mut Vec<TableRef>,
) {
    let Some((first, more)) = parts.split_first() else {
        if rest.is_empty()
            && let (Some(s), Some(t)) = (schema, table)
        {
            out.push(TableRef::new(s, t));
        }
        return;
    };
    match first {
        Part::Text(t) => {
            if let Some(r) = rest.strip_prefix(t.as_str()) {
                fill(more, r, schema, table, out);
            }
        }
        Part::Schema | Part::Table => {
            for end in 1..=rest.len() {
                // Inside a character (a name isn't ASCII only): no name ends here.
                let Some((name, r)) = rest.split_at_checked(end) else {
                    continue;
                };
                if *first == Part::Schema {
                    fill(more, r, Some(name), table, out);
                } else {
                    fill(more, r, schema, Some(name), out);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debezium_s_names_round_trip() {
        let t = TopicTemplate::new("{prefix}.{schema}.{table}", Some("shop"));
        let orders = TableRef::new("public", "orders");
        assert_eq!(t.topic(&orders), "shop.public.orders");
        assert_eq!(t.tables("shop.public.orders"), vec![orders]);
        assert_eq!(t.tables("shop.public"), vec![]);
        assert_eq!(t.tables("other.public.orders"), vec![]);
        assert_eq!(t.tables("shop.public.orders.x").len(), 2, "ambiguous");
        assert_eq!(t.tables("shop._data_avalanche_markers"), vec![]);
        assert_eq!(t.text(), "shop.{schema}.{table}");
    }

    #[test]
    fn the_table_may_come_first() {
        let t = TopicTemplate::new("cdc-{table}-{schema}", None);
        assert_eq!(
            t.tables("cdc-orders-sales"),
            vec![TableRef::new("sales", "orders")]
        );
        assert_eq!(
            t.topic(&TableRef::new("sales", "orders")),
            "cdc-orders-sales"
        );
        assert_eq!(t.text(), "cdc-{table}-{schema}");
    }

    /// A topic name that isn't ASCII: every split is between characters.
    #[test]
    fn a_name_that_isnt_ascii_fills_the_template() {
        let t = TopicTemplate::new("{prefix}.{schema}.{table}", Some("shop"));
        assert_eq!(
            t.tables("shop.público.órdenes"),
            vec![TableRef::new("público", "órdenes")]
        );
    }
}
