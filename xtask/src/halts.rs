//! `reference/halt-codes.md`: every code a table or a pipeline halts with, from the catalogue in
//! core (`data_avalanche_core::HALT_CODES`). An index: each code's `when` and a link to the
//! runbook section that says what to do.

use std::fmt::Write;

use data_avalanche_core::{HALT_CODES, HaltScope};

use crate::{BASE, cell, header};

/// `text` with its first letter upper case.
fn capital(text: &str) -> String {
    let mut chars = text.chars();
    chars
        .next()
        .map(|c| c.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

fn section(out: &mut String, title: &str, intro: &str, scope: HaltScope) {
    let _ = writeln!(out, "## {title}\n\n{intro}\n");
    for c in HALT_CODES.iter().filter(|c| c.scope == scope) {
        let _ = writeln!(
            out,
            "### `{}`\n\n{}.\n\n[What to do]({BASE}/{})\n",
            c.code,
            cell(&capital(c.when)),
            c.runbook,
        );
    }
}

pub(crate) fn page() -> String {
    let mut out = header(
        "Halt codes",
        "Every code a table or a pipeline halts with, when it comes, and where to fix it.",
        4,
        "the halt-code catalogue (`data_avalanche_core::HALT_CODES`)",
    );
    let _ = write!(
        out,
        "A halt shows in three places: `GET /v1/pipelines/{{id}}` (a table's in `halted_tables`, \
         a pipeline's in `error` with its `code`), the admin console, and the \
         [events]({BASE}/deployment/events/) (`table.halted` for a table, `pipeline.error` for a \
         pipeline). Each code below says when it comes and links the section of the runbooks \
         that says what to do.\n\n",
    );
    section(
        &mut out,
        "Table halts",
        "The table stops and the pipeline's other tables go on. A snapshot job copies it afresh once the cause is fixed.",
        HaltScope::Table,
    );
    section(
        &mut out,
        "Pipeline errors",
        "The whole pipeline stops in `error` and waits for an operator.",
        HaltScope::Pipeline,
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_page_has_a_heading_and_a_link_per_code() {
        let page = page();
        for c in HALT_CODES {
            assert!(
                page.contains(&format!("\n### `{}`\n", c.code)),
                "{}",
                c.code
            );
            assert!(
                page.contains(&format!("]({BASE}/{})", c.runbook)),
                "{}",
                c.code
            );
        }
    }
}
