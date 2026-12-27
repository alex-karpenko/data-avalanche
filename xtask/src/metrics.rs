//! `reference/metrics.md`: every metric family `/metrics` exports, from the exporter's own text
//! (`data_avalanche_telemetry::catalogue`): name, type, labels and HELP.

use std::fmt::Write;

use data_avalanche_telemetry::{MetricFamily, catalogue};

use crate::{BASE, cell, header};

/// A family's labels, each in code.
fn labels(family: &MetricFamily) -> String {
    if family.labels.is_empty() {
        return "none".to_owned();
    }
    family
        .labels
        .iter()
        .map(|l| {
            if family.per_table && l == "table" {
                "`table` (with `per_table`)".to_owned()
            } else {
                format!("`{l}`")
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn page() -> String {
    let families = catalogue();
    let mut out = header(
        "Metrics",
        "Every metric family a node exports at /metrics: its type, its labels and what it measures.",
        5,
        "the exporter's own text (`data_avalanche_telemetry::catalogue`)",
    );
    out.push_str(
        "Every pipeline series has the labels `pipeline`, `source_host` and `source_db`. A \
         family's own labels follow them in the table.\n\n",
    );
    let mut tabled: Vec<String> = families
        .iter()
        .filter(|f| f.per_table)
        .map(|f| format!("`{}`", f.name))
        .collect();
    tabled.sort();
    let _ = writeln!(
        out,
        "With `sink.metrics.per_table` a `table` label is added to {}. Without it the label is \
         absent and each series is the pipeline's total.\n",
        tabled.join(", ")
    );
    out.push_str("| Name | Type | Labels | Meaning |\n|---|---|---|---|\n");
    for f in &families {
        let _ = writeln!(
            out,
            "| `{}` | {} | {} | {} |",
            f.name,
            f.kind,
            labels(f),
            cell(&f.help)
        );
    }
    let _ = write!(
        out,
        "\nThe alerts and dashboards built on these families are in [Observability]({BASE}/deployment/observability/).\n"
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_family_appears_once() {
        let page = page();
        for f in catalogue() {
            assert_eq!(
                page.matches(&format!("| `{}` |", f.name)).count(),
                1,
                "{}",
                f.name
            );
        }
        assert!(page.contains(&format!("]({BASE}/deployment/observability/)")));
    }
}
