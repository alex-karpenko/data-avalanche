//! The topics the pipeline's own Kafka sink writes, on the cluster the source reads (S-M21j.6).

use std::collections::BTreeMap;

use data_avalanche_config::{Pipeline, SinkType, SourceType, broker_key};
use data_avalanche_core::TableRef;
use data_avalanche_kafka::table_topic;

/// The Kafka sink of a pipeline whose source reads the same cluster: the two broker lists have a
/// broker in common, compared as V-169 compares them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Written {
    /// `sink.kafka.topic` and `sink.prefix`.
    template: String,
    prefix: String,
}

impl Written {
    /// `None` when the sink isn't Kafka, or the lists have no broker in common (they may still
    /// reach one cluster, which a config can't tell).
    pub fn of(pipeline: &Pipeline) -> Option<Self> {
        let (SourceType::Kafka, SinkType::Kafka) = (pipeline.source.kind, pipeline.sink.kind)
        else {
            return None;
        };
        let (from, to) = (
            pipeline.source.kafka.as_ref()?,
            pipeline.sink.kafka.as_ref()?,
        );
        let read: Vec<String> = from
            .client
            .brokers
            .iter()
            .map(|b| broker_key(&b.to_string()))
            .collect();
        to.client
            .brokers
            .iter()
            .any(|b| read.contains(&broker_key(&b.to_string())))
            .then(|| Self {
                template: to.topic.clone(),
                prefix: pipeline.sink.prefix.clone(),
            })
    }

    /// The topics the sink writes `tables` to, each with a table it writes there. A topic of the
    /// source among them is none of its tables: it holds the pipeline's own output. `tables` are
    /// those the pipeline's patterns select, its own outputs among them, so a chain (`orders`,
    /// `orders_v2`, `orders_v2_v2`) is named whole. A table the patterns leave out isn't written,
    /// so the topic it would go to is somebody else's, and may be read.
    pub fn topics<'a>(
        &self,
        tables: impl IntoIterator<Item = &'a TableRef>,
    ) -> BTreeMap<String, TableRef> {
        tables
            .into_iter()
            .map(|t| (table_topic(&self.template, &self.prefix, t), t.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use data_avalanche_config::{FingerprintKey, load_str};

    use super::*;

    /// A pipeline `p` reading `shop.{schema}.{table}` on `k1:9092, k2:9092`; `sink` is its sink's
    /// line.
    fn pipeline(sink: &str) -> Pipeline {
        let yaml = format!(
            r#"
config_version: 1
globals:
  state: {{ bucket: state }}
pipelines:
  p:
    id: p
    source:
      type: kafka
      kafka: {{ brokers: ["k1:9092", "k2:9092"], security_protocol: plaintext, prefix: shop }}
    tables: {{ include: ["public.*"] }}
    state: {{ bucket: state }}
    {sink}
"#
        );
        load_str(
            &yaml,
            &BTreeMap::new(),
            &FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("test pipeline: {r:?}"))
        .config
        .pipelines
        .into_values()
        .next()
        .unwrap()
    }

    fn kafka(brokers: &str, more: &str) -> Pipeline {
        pipeline(&format!(
            "sink: {{ type: kafka, write_mode: changelog, prefix: out, kafka: {{ brokers: [{brokers}], security_protocol: plaintext{more} }} }}"
        ))
    }

    /// The topics the sink writes `tables` (`schema.table`) to, under its `topic` template.
    fn own(template: &str, tables: &[&str]) -> Vec<String> {
        let p = kafka("\"k1:9092\"", &format!(", topic: \"{template}\""));
        let tables: Vec<TableRef> = tables
            .iter()
            .map(|t| {
                let (schema, name) = t.split_once('.').unwrap();
                TableRef::new(schema, name)
            })
            .collect();
        let written = Written::of(&p).expect("one cluster").topics(&tables);
        written.into_keys().collect()
    }

    /// The sink counts when it is Kafka and lists one of the source's brokers, as V-169 compares
    /// them: in any order, the host's case and a trailing dot aside.
    #[test]
    fn a_sink_counts_on_the_source_s_cluster_alone() {
        let on = |p: Pipeline| Written::of(&p).is_some();
        for shared in ["\"k1:9092\"", "\"k9:9092\", \"K2.:9092\""] {
            assert!(on(kafka(shared, "")), "{shared}");
        }
        for other in ["\"k9:9092\"", "\"k1:9093\""] {
            assert!(!on(kafka(other, "")), "{other}");
        }
        assert!(!on(pipeline(
            "sink: { type: delta, bucket: lake, prefix: out }"
        )));
    }

    /// The topic each table is written to, a chain of them whole, whichever placeholders the
    /// template has.
    #[test]
    fn the_sink_s_topics_are_named_from_its_template() {
        let v2 = "shop.{schema}.{table}_v2";
        assert_eq!(own(v2, &["public.orders"]), ["shop.public.orders_v2"]);
        assert_eq!(
            own(
                v2,
                &["public.orders", "public.orders_v2", "public.orders_v2_v2"]
            ),
            [
                "shop.public.orders_v2",
                "shop.public.orders_v2_v2",
                "shop.public.orders_v2_v2_v2"
            ]
        );
        // One topic for a table and what it is written to: itself.
        assert_eq!(
            own("shop.public.{table}", &["public.orders"]),
            ["shop.public.orders"]
        );
        // One topic for many tables.
        for (template, topic) in [
            ("shop.{schema}.all", "shop.public.all"),
            ("shop.all.{table}", "shop.all.orders"),
            ("shop.all.changes", "shop.all.changes"),
        ] {
            assert_eq!(own(template, &["public.orders"]), [topic]);
        }
        // `{prefix}` is `sink.prefix`.
        assert_eq!(
            own("shop.{prefix}.{table}", &["public.orders"]),
            ["shop.out.orders"]
        );
    }
}
