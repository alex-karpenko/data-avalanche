//! `reference/validation-rules.md`: every V-rule of config §13, and which key or block each one
//! checks (read from the rule's "Path / Scope" column).

use std::collections::BTreeSet;
use std::fmt::Write;

use data_avalanche_config::{RULES, RuleSeverity, config_keys};

use crate::{cell, header};

/// What a rule's "Path / Scope" names, as the configuration reference places it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum RuleTarget {
    /// One key (`globals.cluster.tokens`).
    Key(String),
    /// A block (`pipelines.*.source`): the rule relates its keys.
    Block(String),
    /// Neither: the whole file, a pipeline's name, any `${VAR}`.
    Elsewhere,
}

/// The paths a rule's "Path / Scope" text names, for each alternative of `a / b`: each item of
/// its list (`a.b, c, d`; a comma inside `{x,y}` doesn't split it), each with the spellings it
/// may have. An item's path is its leading dotted one (`globals.api.auth` of
/// `globals.api.auth = basic`), each branch of `{x,y}`; a pipeline's field (`source.host`) under
/// `pipelines.*`. An item after the first is itself, else a key beside the first item's (beside
/// each of its branches': `sink.kafka.schema_registry.url, user` names
/// `sink.kafka.schema_registry.user`).
pub(crate) fn named_paths(field: &str) -> Vec<Vec<Vec<String>>> {
    field
        .split(" / ")
        .map(|alternative| {
            let mut parents: Vec<String> = Vec::new();
            let mut items = Vec::new();
            for (i, item) in list_items(alternative).into_iter().enumerate() {
                for path in leading_paths(item) {
                    let mut spellings = vec![placed(&path)];
                    if i == 0 {
                        if let Some((p, _)) = path.rsplit_once('.')
                            && !parents.iter().any(|q| q == p)
                        {
                            parents.push(p.to_owned());
                        }
                    } else {
                        for p in &parents {
                            spellings.push(placed(&format!("{p}.{path}")));
                        }
                    }
                    items.push(spellings);
                }
            }
            items
        })
        .collect()
}

/// `text` split at each `, ` outside braces.
fn list_items(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let (mut depth, mut start) = (0usize, 0);
    for (i, c) in text.char_indices() {
        match c {
            '{' => depth += 1,
            '}' => depth = depth.saturating_sub(1),
            ',' if depth == 0 && text[i + 1..].starts_with(' ') => {
                out.push(&text[start..i]);
                start = i + 2;
            }
            _ => {}
        }
    }
    out.push(&text[start..]);
    out
}

/// The dotted paths `item` leads with (each branch of `{x,y}`), without `pipelines.*`.
fn leading_paths(item: &str) -> Vec<String> {
    let lead: String = item
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || "._{},".contains(*c))
        .collect();
    let lead = lead
        .strip_prefix("pipeline.")
        .unwrap_or(&lead)
        .trim_end_matches(['.', ',']);
    let expanded = match (lead.find('{'), lead.find('}')) {
        (Some(open), Some(close)) if open < close => lead[open + 1..close]
            .split(',')
            .map(|branch| format!("{}{branch}{}", &lead[..open], &lead[close + 1..]))
            .collect(),
        _ => vec![lead.to_string()],
    };
    expanded.into_iter().filter(|p| !p.is_empty()).collect()
}

/// A path as the config's keys name it: a pipeline's under `pipelines.*`.
fn placed(path: &str) -> String {
    if path.starts_with("globals") || path == "config_version" {
        path.to_owned()
    } else {
        format!("pipelines.*.{path}")
    }
}

/// Each rule with the key or block of the config file it checks; a rule naming several gets one
/// entry each. A list whose first item names no key or block (prose that names a path later)
/// places nothing.
pub(crate) fn targets() -> Vec<(&'static str, RuleTarget)> {
    let keys: BTreeSet<String> = config_keys().into_iter().map(|k| k.path).collect();
    let target = |path: &str| {
        if keys.contains(path) {
            Some(RuleTarget::Key(path.to_owned()))
        } else if keys.iter().any(|k| k.starts_with(&format!("{path}."))) {
            Some(RuleTarget::Block(path.to_owned()))
        } else {
            None
        }
    };
    let mut out = Vec::new();
    for rule in RULES {
        let mut placed = false;
        for items in named_paths(rule.field) {
            for (i, spellings) in items.iter().enumerate() {
                match spellings.iter().find_map(|s| target(s)) {
                    Some(t) => {
                        placed = true;
                        out.push((rule.id, t));
                    }
                    None if i == 0 => break,
                    None => {}
                }
            }
        }
        if !placed {
            out.push((rule.id, RuleTarget::Elsewhere));
        }
    }
    out
}

pub(crate) fn page() -> String {
    let mut out = header(
        "Validation rules",
        "The rules a config file must pass, from the config's master validation table.",
        2,
        "the config model (`data_avalanche_config::RULES`)",
    );
    out.push_str(
        "A config with any **error** is rejected whole: at startup the node refuses to start, \
         and on a reload the running config stays in force. A **warning** is logged and the config \
         loads. `POST /v1/config/validate` runs the same checks without applying anything. \
         Rules marked *error and warning* error outside a hard range and warn outside the \
         recommended one.\n\n\
         | Rule | Severity | Where | Rule text |\n|---|---|---|---|\n",
    );
    for rule in RULES {
        let severity = match rule.severity {
            RuleSeverity::Error => "error",
            RuleSeverity::Warning => "warning",
            RuleSeverity::ErrorAndWarning => "error and warning",
        };
        let _ = writeln!(
            out,
            "| <span id=\"{}\"></span>{} | {severity} | {} | {} |",
            rule.id.to_lowercase(),
            rule.id,
            cell(&format!("`{}`", rule.field.replace('`', ""))),
            cell(rule.text),
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_later_item_may_sit_beside_any_branch_of_the_first() {
        let paths = named_paths("a.{b.x,c.y}, z");
        let last = paths[0].last().unwrap();
        assert!(last.contains(&placed("a.b.z")), "{last:?}");
        assert!(last.contains(&placed("a.c.z")), "{last:?}");
    }

    #[test]
    fn a_rule_names_its_key_its_block_or_neither() {
        let target = |id: &str| {
            targets()
                .into_iter()
                .filter(|(i, _)| *i == id)
                .map(|(_, t)| t)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            target("V-026"),
            [RuleTarget::Key("globals.cluster.tokens".into())]
        );
        assert_eq!(
            target("V-001"),
            [RuleTarget::Block("pipelines.*.source".into())]
        );
        assert_eq!(
            target("V-011"),
            [
                RuleTarget::Key("pipelines.*.source.postgres.publication".into()),
                RuleTarget::Key("pipelines.*.source.postgres.slot".into()),
            ]
        );
        assert_eq!(
            target("V-049"),
            [RuleTarget::Key("globals.api.auth".into())]
        );
        assert_eq!(target("V-063"), [RuleTarget::Elsewhere]);
        // A list names each of its items, a later one beside the first item's key.
        let kafka = |k: &str| RuleTarget::Key(format!("pipelines.*.sink.kafka.{k}"));
        let source = |k: &str| RuleTarget::Key(format!("pipelines.*.source.kafka.{k}"));
        assert_eq!(
            target("V-157"),
            [
                kafka("schema_registry.url"),
                kafka("schema_registry.user"),
                kafka("schema_registry.password"),
                kafka("schema_registry.credentials_file"),
                RuleTarget::Block("pipelines.*.sink.kafka.schema_registry.tls".into()),
                source("schema_registry.url"),
                source("schema_registry.user"),
                source("schema_registry.password"),
                source("schema_registry.credentials_file"),
                RuleTarget::Block("pipelines.*.source.kafka.schema_registry.tls".into()),
            ]
        );
        assert_eq!(
            target("V-148"),
            [
                kafka("security_protocol"),
                kafka("sasl.mechanism"),
                kafka("compression"),
                kafka("encoding"),
                kafka("schema_registry.subject_strategy"),
                source("security_protocol"),
                source("sasl.mechanism"),
                source("envelope"),
                source("encoding"),
                source("schema_registry.subject_strategy"),
            ]
        );
        assert_eq!(
            target("V-065"),
            [
                RuleTarget::Block("globals.api".into()),
                RuleTarget::Block("pipelines.*.source".into()),
                RuleTarget::Block("pipelines.*.sink.iceberg.catalog.hive".into()),
            ]
        );
        // A condition after the list (`, when …`) names nothing; nor does a comma in braces.
        assert_eq!(
            target("V-159"),
            [RuleTarget::Key("pipelines.*.sink.prefix".into())]
        );
        assert_eq!(
            target("V-135"),
            [RuleTarget::Key("globals.console.enabled".into())]
        );
        // Prose whose first item names no key places nothing, though it names paths later.
        assert_eq!(target("V-068"), [RuleTarget::Elsewhere]);
    }
}
