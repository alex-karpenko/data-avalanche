---
updated: 2026-12-05
domain: Architecture
tags: [v1.1.1, implementation-plan, m17c, jiff, chrono, humantime, durations, timestamps, dependencies]
resolves: [DA-DEP-6]
---

# M17c — jiff Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Nothing of ours depends on an unmaintained crate (DA-DEP-6): our times move from
chrono to `jiff`, and the config's durations from `humantime` to a grammar of our own, pinned by
our tests and written into the spec (spec patch S-M17c). What 1.1.0 wrote, 1.1.1 reads, and the
other way round.

**Architecture:**

- **The config's durations** (Task 1, `config`): `units.rs` parses and formats durations itself.
  It reads every text `humantime` 2.4 read (every unit and its spellings, terms with and without
  spaces, fractions) to the same value, but a number split by a space (`1 0s`, D-M17c.1); it formats as `humantime` did below a month,
  and with days as its largest unit above (`90days 1h`, which `humantime` wrote
  `2months 29days 3h 52m 48s`). `humantime` leaves the workspace's dependencies.
- **MySQL's calendar** (Task 2, `source-mysql`): the dates and times the decoder and the
  snapshot's keyset parameters convert go through `jiff::civil`, counted from 1970-01-01 by the
  calendar's own arithmetic: MySQL's last DATETIME (9999-12-31 23:59:59.999999) is past the last
  `jiff::Timestamp` (9999-12-30T22:00Z). `jiff` joins the workspace's dependencies.
- **Our times** (Task 3, `state`, `pipeline`, `cluster`, `api`, the binary): every
  `DateTime<Utc>` becomes a `jiff::Timestamp`, every `chrono::Duration` a `jiff::SignedDuration`.
  The state documents keep their RFC 3339 times, the events' and charts' object keys their exact
  names, the API its RFC 3339 times. chrono leaves the workspace's dependencies.

**Tech Stack:** Rust 1.100.1 (edition 2024). `jiff` 1.1 with `default-features = false` and
`std`, `serde`, `perf-inline`: no time zone database, since every time of ours is UTC. chrono
0.4.45 and `humantime` 2.4.0 stay in `Cargo.lock` as dependencies of arrow, DataFusion, delta-rs
and `object_store`, so `.cargo/audit.toml` keeps their exceptions (`cargo xtask audit --check` still
matches them).

**Spec:**
- `doc/specs/Configuration_Specification.md` §4.1 Duration: **spec patch S-M17c**, proposed
  below.
- `doc/analysis/CDC_Design_Gap_Analysis_v1.md` DA-DEP-6 (§75.1, §77, §79).
- `doc/research/Type_Mapping.md` (the representation of dates and timestamps: days and
  microseconds since the epoch, which no calendar type replaces).

### Spec patch S-M17c (approved 2026-12-05, applied)

§4.1 Duration names `humantime`, which 1.1.1 no longer uses. Its first two sentences:

> Human-readable duration strings parsed by the `humantime` grammar: `200ms`, `5s`, `60s`,
> `6h`, `1h30m`. Bare integers are **not** durations except where a field is explicitly an
> integer count (e.g., `flush.seconds`, `flush.rows`).

become:

> Human-readable duration strings: one or more terms, each a non-negative number and its unit,
> which add up: `200ms`, `5s`, `60s`, `6h`, `1h30m`, `1h 30m`, `1.5h`. A number may have a
> decimal fraction, which must come to a whole number of nanoseconds; spaces may separate the
> terms, and a number from its unit. The units, each with the names it also takes: `ns` (`nsec`,
> `nanos`), `us` (`µs`, `usec`), `ms` (`msec`, `millis`), `s` (`sec`, `secs`, `second`,
> `seconds`), `m` (`min`, `mins`, `minute`, `minutes`), `h` (`hr`, `hrs`, `hour`, `hours`), `d`
> (`day`, `days`), `w` (`wk`, `wks`, `week`, `weeks`), `M` (`month`, `months`: 30.44 days) and
> `y` (`yr`, `yrs`, `year`, `years`: 365.25 days). This is the grammar `humantime` 2.4 read,
> but for a number split by a space (`1 0s`, which it read as `10s`).
> Bare integers are **not** durations, but `0`, which is zero, and except where a field is
> explicitly an integer count (e.g., `flush.seconds`, `flush.rows`).

The last sentence (the `*_interval`, `*_timeout`, `heartbeat` and `timeouts.*` fields) is
unchanged. The bare `0` is no change of behaviour: `humantime` read it as zero, and so has every
release (`durations_need_a_unit_except_zero`); the spec now says so.

## Global Constraints

- Toolchain `1.100.1`, edition `2024`. `unsafe_code = "forbid"`. Before every commit these pass:
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`.
- **What 1.1.0 wrote, 1.1.1 reads; what 1.1.1 writes, 1.1.0 reads** (an upgrade, a rollback):
  - every state document's times are RFC 3339 in UTC (`…Z`);
  - the events' and charts' object keys are named exactly as before (`events/<day>/<HHMMSS.ffffff>Z-…`,
    `history/<day>/…/<HH>-…`): their order and their days are what listing and pruning go by;
  - every duration a config could hold reads as the same value, but a number split by a space
    (`1 0s`), which is refused (D-M17c.1).
- **Nothing a user sees changes**, but two forms, both read back the same: a time's fraction
  carries only the digits it needs (`10:00:00.12Z`, not `10:00:00.120Z`), and a duration of a
  month or more is written in days (`90days 1h`).
- **Every time of ours is UTC**: no time zone database (`jiff` without its default features).
- **Test gates:** plain `cargo test` stays hermetic. The source and state suites run against the
  emulators with `DATA_AVALANCHE_IT=1` (`test-infra/up.sh`); the E2E suite with
  `--features e2e-hooks`, `--test-threads=1`, on PostgreSQL and on MySQL
  (`DATA_AVALANCHE_E2E_SOURCE=mysql`).
- **The site follows the behaviour in the same milestone** (`doc/v1.0/README.md`).
- **Code blocks:**
  - They are the verified content (built and run in a scratch workspace before this plan was
    presented; see Verification), already formatted.
  - Every block is a `git apply`-ready diff. A task's diffs apply in the order given, after the
    earlier tasks'; Step 3's diffs apply on top of Step 1's (a source file with inline tests gets
    its test in Step 1 and the rest in Step 3).
  - `Cargo.lock` is written by cargo.
- One commit per task, with the message given. Every commit ends with the session's attribution
  trailer, if one is configured.

## Review Focus

The inputs most likely to hurt someone running 1.1.1. Each is pinned by a test in the task after
the arrow.

1. **A state document from the other version** (an upgrade reads what 1.1.0 wrote, a rollback
   what 1.1.1 wrote): 1.1.0's fractions come in groups of three digits, an older writer may use
   `+00:00` → Task 3 (`lease_times_read_and_write_as_rfc_3339`: both forms read, the written form
   is RFC 3339 in UTC; that chrono reads jiff's form is in Verification).
2. **An object key named differently**: an event or chart chunk under another name sorts into
   another place, or another day, and listing, paging and pruning miss it → Task 3
   (`a_key_orders_by_time_and_names_the_day` with a nanosecond time, cut to microseconds as
   before; the charts' `chart_key` tests as they are).
3. **A MySQL date at an end of the calendar**: 9999-12-31 is past the last `jiff::Timestamp`, so
   converting through a timestamp would halt the table on its last day, and refuse it as a
   snapshot's key → Task 2 (`dates_at_the_ends_of_the_calendar`,
   `a_key_at_the_ends_of_the_calendar_is_a_parameter`); the live suite's
   `every_key_type_walks_in_the_servers_order` found it.
4. **A config duration written for `humantime`**: a long unit name (`2hours`), spaces
   (`1h 30m`, `5 s`), a fraction (`1.5s`), a month or a year → Task 1
   (`durations_read_every_unit_and_its_spellings`), and what still isn't one
   (`durations_refuse_what_is_not_one`).
5. **A duration in a message or the reload diff**: it must read back as the value it shows
   → Task 1 (`durations_format_and_read_back`).

## Decisions and rulings

- **D-M17c.1 The grammar is `humantime`'s** (Task 1). Every text `humantime` 2.4 read still
  reads, to the same value; a fraction finer than a nanosecond is refused (as before), one
  `humantime` refused for being inexact in whole seconds above an hour (`1.0001h`) now reads.
  Its oddity goes: a number split by a space (`1 0s`, which read as 10 s) is refused, so a config
  that holds one no longer loads; its message names the duration.
  The messages are ours (`unknown unit "S"; use ns, us, ms, s, m, h, d, w, M or y`).
- **D-M17c.2 The text form names days at most** (Task 1). `humantime` wrote a month (30.44 days)
  and a year (365.25 days), which turned a round `90d` into `2months 29days 2h 52m 48s`; ours
  writes `90days`. Below a month the two write the same. The form appears in messages, the reload
  diff and the resolved config; each reads back to its value.
- **D-M17c.3 `jiff` without a time zone database** (Tasks 2, 3). Every time of ours is UTC: a
  `Timestamp`, or a `civil` date and time read in UTC (`jiff::tz::Offset::UTC`). The default
  features would bundle or look up the zoneinfo database for nothing.
- **D-M17c.4 MySQL's calendar by civil arithmetic** (Task 2). A `jiff::Timestamp` spans
  -9999-01-02T01:59:59Z to 9999-12-30T22:00:00Z; MySQL's DATE and DATETIME end at 9999-12-31. The
  decoder and the keyset parameters count from 1970-01-01 00:00 with `civil::DateTime`'s own
  arithmetic, which spans the whole calendar. (The values themselves stay days and microseconds
  since the epoch, as `Type_Mapping` has them.)
- **D-M17c.5 The time formats** (Task 3). `jiff`'s serde writes RFC 3339 in UTC with only the
  fraction digits needed (`.12Z`), chrono's in groups of three (`.120Z`); each reads the other's,
  and `+00:00`. Object keys keep their explicit formats (`strftime`, `%.6f` cuts to microseconds
  as chrono's did). The few whole-second strings (a console session's end, in a message and the
  session API) keep `%Y-%m-%dT%H:%M:%SZ`, which cuts the fraction as chrono's `SecondsFormat::Secs`
  did.
- **D-M17c.6 No conversion at arrow's or delta-rs's edge** (Task 3). DA-DEP-6 planned for one;
  none is needed: our values reach arrow as days and microseconds, and nothing of ours hands
  delta-rs a chrono type. chrono and `humantime` stay only as their dependencies.
- **D-M17c.7 Timestamps differ by a `SignedDuration`** (Task 3). In `jiff` 1.1,
  `Timestamp - Timestamp` is a `SignedDuration` (and `Timestamp ± SignedDuration` a `Timestamp`),
  so the arithmetic reads as chrono's did; `as_secs`, `as_millis` replace `num_seconds`,
  `num_milliseconds`, and `SignedDuration::try_from` / `Duration::try_from` replace
  `from_std` / `to_std`.

## File map

| File | Task | What changes |
|---|---|---|
| `Cargo.toml` | 1, 2, 3 | `humantime` goes (1); `jiff` joins (2); `chrono` goes (3) |
| `crates/data-avalanche-config/src/units.rs`, `field_docs.rs`, `Cargo.toml` | 1 | the duration grammar and its text form; the reference check reads durations with it |
| `docs/src/content/docs/configuration/overview.md` | 1 | the durations' grammar |
| `crates/data-avalanche-source-mysql/src/value.rs`, `snapshot.rs`, `Cargo.toml` | 2 | the calendar through `jiff::civil` |
| `crates/data-avalanche-state/src/*.rs`, `tests/*.rs`, `Cargo.toml` | 3 | the documents' times, the events' and charts' keys and days |
| `crates/data-avalanche-pipeline/src/*.rs`, `Cargo.toml` | 3 | the worker's times |
| `crates/data-avalanche-cluster/src/*.rs`, `Cargo.toml` | 3 | the controller's, gossip's, history's times |
| `crates/data-avalanche-api/src/*.rs`, `Cargo.toml` | 3 | the API's times, its parsing of `since`/`until` |
| `crates/data-avalanche/src/startup.rs`, `tests/*`, `Cargo.toml` | 3 | the anchor's time, the E2E and load tests' |
| `crates/data-avalanche-core/src/value.rs` | 3 | a comment that named chrono |
| `doc/v1.1/README.md` | 3 | the 1.1.1 release notes: the two forms |

## Verification (where the code came from)

Every block below was built and run in a scratch workspace on `a4301ad`, task by task. The
MySQL source's four TLS tests (`tls::`) were skipped there with `--skip tls::`: their
certificates are generated into the repository's `test-infra/.tls`, which a worktree doesn't
have. They touch no time code, and run in the repository at execution:

- after each task: `cargo fmt --all --check`, both clippy runs and `cargo test --workspace`
  (1882, 1884 and 1885 passed);
- after Task 2: the MySQL source's suite against the emulators (`DATA_AVALANCHE_IT=1`, 165 passed, the four TLS tests skipped);
- after Task 3: the state, pipeline, cluster, API and MySQL source suites against the emulators
  (`DATA_AVALANCHE_IT=1`, 1074 passed, the same four skipped); the E2E suite on PostgreSQL 18 (69/69, 897 s) and MySQL 8.4 (69/69, 827 s);
  `cargo xtask docs --check` and `cargo xtask audit --check` pass;
- the formats, with chrono 0.4.45 and `jiff` 1.1.0 side by side: each reads the other's RFC 3339
  (`.120Z` and `.12Z`, `+00:00`); `%.6f` cuts a nanosecond time to the same microseconds; the
  whole-second form is the same string;
- `humantime` 2.4.0's grammar from its source (`src/duration.rs`): its units and their names,
  its fractions, its spaces; Task 1's table is those inputs and their values. `humantime` 2.4.0
  and the new grammar side by side on the edges D-M17c.1 names: `1.0001h` (refused; 3600.36 s),
  `1 0s` (10 s; refused), `1e3s` and `1_000s` (both refuse); `90d` formatted
  `2months 29days 2h 52m 48s` (`90days`);
- the live suite's `every_key_type_walks_in_the_servers_order` failed on a DATE key of
  9999-12-31 when the keyset parameter went through a `jiff::Timestamp`, which D-M17c.4 settles.

The blocks were then replayed from this document on the branch's commit before Task 1 (with
`git apply`, task by task, cargo writing `Cargo.lock`), and the result matched the scratch
workspace byte for byte.

---

## Tasks

### Task 1: The config's own duration grammar

**Files:**
- Modify: `crates/data-avalanche-config/src/units.rs` (`parse_duration`, `format_duration`, their
  tests), `crates/data-avalanche-config/src/field_docs.rs` (its test module),
  `crates/data-avalanche-config/Cargo.toml`, `Cargo.toml`
- Modify: `docs/src/content/docs/configuration/overview.md`

**Interfaces:**
- Consumes: nothing new.
- Produces: `parse_duration(&str) -> Result<Duration, String>` and
  `format_duration(Duration) -> String`, `pub(crate)` as before, without `humantime`.

- [ ] **Step 1: Write the failing tests**

```diff
diff --git a/crates/data-avalanche-config/src/units.rs b/crates/data-avalanche-config/src/units.rs
index f6866c9..aa8f064 100644
--- a/crates/data-avalanche-config/src/units.rs
+++ b/crates/data-avalanche-config/src/units.rs
@@ -190,6 +190,111 @@ mod tests {
         assert_eq!(format_duration(Duration::from_secs(15)), "15s");
     }
 
+    /// The grammar of config §4.1, which `humantime` 2.4 read before: every spelling of every
+    /// unit, terms with and without spaces, fractions.
+    #[test]
+    fn durations_read_every_unit_and_its_spellings() {
+        let ns = |n: u64| Duration::from_nanos(n);
+        let s = Duration::from_secs;
+        for (text, want) in [
+            ("1ns", ns(1)),
+            ("1nsec", ns(1)),
+            ("1nanos", ns(1)),
+            ("1us", ns(1_000)),
+            ("1µs", ns(1_000)),
+            ("1usec", ns(1_000)),
+            ("1ms", ns(1_000_000)),
+            ("1msec", ns(1_000_000)),
+            ("1millis", ns(1_000_000)),
+            ("1s", s(1)),
+            ("1sec", s(1)),
+            ("2secs", s(2)),
+            ("1second", s(1)),
+            ("2seconds", s(2)),
+            ("1m", s(60)),
+            ("1min", s(60)),
+            ("3mins", s(180)),
+            ("1minute", s(60)),
+            ("2minutes", s(120)),
+            ("1h", s(3_600)),
+            ("1hr", s(3_600)),
+            ("2hrs", s(7_200)),
+            ("1hour", s(3_600)),
+            ("2hours", s(7_200)),
+            ("1d", s(86_400)),
+            ("1day", s(86_400)),
+            ("2days", s(172_800)),
+            ("1w", s(604_800)),
+            ("1wk", s(604_800)),
+            ("2wks", s(1_209_600)),
+            ("1week", s(604_800)),
+            ("2weeks", s(1_209_600)),
+            ("1M", s(2_630_016)),
+            ("1month", s(2_630_016)),
+            ("2months", s(5_260_032)),
+            ("1y", s(31_557_600)),
+            ("1yr", s(31_557_600)),
+            ("2yrs", s(63_115_200)),
+            ("1year", s(31_557_600)),
+            ("2years", s(63_115_200)),
+            ("1h 30m", s(5_400)),
+            ("1m30s", s(90)),
+            ("5 s", s(5)),
+            (" 1h  30m ", s(5_400)),
+            ("1.5s", ns(1_500_000_000)),
+            ("0.5h", s(1_800)),
+            ("2.25ms", ns(2_250_000)),
+            ("0s", Duration::ZERO),
+        ] {
+            assert_eq!(parse_duration(text), Ok(want), "{text:?}");
+        }
+    }
+
+    #[test]
+    fn durations_refuse_what_is_not_one() {
+        for (text, why) in [
+            ("", "empty"),
+            ("   ", "empty"),
+            ("30", "no unit"),
+            ("1h30", "needs a unit"),
+            ("5S", "unknown unit \"S\""),
+            ("1micros", "unknown unit \"micros\""),
+            ("+5s", "expected a number"),
+            ("-5s", "expected a number"),
+            ("5s,", "expected a number"),
+            ("1.s", "digits after the point"),
+            ("1.5ns", "finer than a nanosecond"),
+            ("0.0000000001s", "finer than a nanosecond"),
+            ("99999999999999999999999y", "too large"),
+            ("600000000000y", "too large"),
+        ] {
+            let err = parse_duration(text).unwrap_err();
+            assert!(err.contains(why), "{text:?}: {err}");
+        }
+    }
+
+    /// The text form names days, hours, minutes, seconds and their fractions, as `humantime` did
+    /// below a month; [`parse_duration`] reads each back to the same value.
+    #[test]
+    fn durations_format_and_read_back() {
+        for (d, text) in [
+            (Duration::ZERO, "0s"),
+            (Duration::from_secs(15), "15s"),
+            (Duration::from_secs(90), "1m 30s"),
+            (Duration::from_secs(3_600), "1h"),
+            (Duration::from_secs(5_400), "1h 30m"),
+            (Duration::from_secs(86_400), "1day"),
+            (Duration::from_secs(30 * 86_400), "30days"),
+            (Duration::from_secs(90 * 86_400 + 3_600), "90days 1h"),
+            (Duration::from_millis(200), "200ms"),
+            (Duration::from_millis(1_500), "1s 500ms"),
+            (Duration::new(1, 2_003_004), "1s 2ms 3us 4ns"),
+        ] {
+            assert_eq!(format_duration(d), text);
+            assert_eq!(parse_duration(text), Ok(d), "{text:?}");
+        }
+    }
+
     #[test]
     fn byte_sizes_distinguish_binary_and_decimal_units() {
         assert_eq!("512MiB".parse::<ByteSize>().unwrap().bytes(), 536_870_912);
```

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche-config --lib units::
```

Expected: FAIL: `durations_refuse_what_is_not_one` (`humantime` refuses `"1h30"` with its own words, `time unit needed, for example 30sec or 30ms`) and `durations_format_and_read_back` (`left: "2months 29days 3h 52m 48s"`, `right: "90days 1h"`); the other six pass.

- [ ] **Step 3: Write the grammar**

```diff
diff --git a/Cargo.toml b/Cargo.toml
index cfad153..c264160 100644
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -48,7 +48,6 @@ sqlparser = { version = "=0.64.0", default-features = false, features = ["std"]
 rustls = { version = "0.23", features = ["aws_lc_rs"] }
 toml = { version = "1.2.1", default-features = false, features = ["std", "parse", "serde"] }
 serde-saphyr = { version = "=2.2.0", default-features = false, features = ["deserialize"] }
-humantime = "2.4"
 tracing = "0.1"
 tracing-subscriber = { version = "0.3", default-features = false, features = ["std", "env-filter"] }
 rustls-pki-types = { version = "1", features = ["std"] }
diff --git a/crates/data-avalanche-config/Cargo.toml b/crates/data-avalanche-config/Cargo.toml
index 1816d72..471a97d 100644
--- a/crates/data-avalanche-config/Cargo.toml
+++ b/crates/data-avalanche-config/Cargo.toml
@@ -15,7 +15,6 @@ serde.workspace = true
 serde_json.workspace = true
 serde-saphyr.workspace = true
 thiserror.workspace = true
-humantime.workspace = true
 tracing-subscriber.workspace = true
 rustls-pki-types.workspace = true
 blake3.workspace = true
diff --git a/crates/data-avalanche-config/src/field_docs.rs b/crates/data-avalanche-config/src/field_docs.rs
index 00adb9e..39d96ae 100644
--- a/crates/data-avalanche-config/src/field_docs.rs
+++ b/crates/data-avalanche-config/src/field_docs.rs
@@ -940,6 +940,7 @@ mod tests {
     use serde_json::Value as Json;
 
     use super::*;
+    use crate::units::parse_duration;
     use crate::{ByteSize, FingerprintKey, config_keys, key_mutability, load_str};
 
     #[test]
@@ -1015,7 +1016,7 @@ pipelines:
         match (expects, resolved) {
             (_, Json::Null) => written == "null",
             ("a duration", Json::String(s)) => {
-                humantime::parse_duration(written).ok() == humantime::parse_duration(s).ok()
+                parse_duration(written).ok() == parse_duration(s).ok()
             }
             ("a byte size", Json::Number(n)) => {
                 ByteSize::from_str(written).ok().map(|b| b.bytes()) == n.as_u64()
@@ -1087,7 +1088,7 @@ pipelines:
         assert!(same("a duration", "60s", &Json::String("1m".into())));
         assert!(!same("a duration", "60s", &Json::String("30s".into())));
         assert_eq!(
-            humantime::parse_duration("30d").unwrap(),
+            parse_duration("30d").unwrap(),
             Duration::from_secs(30 * 86_400)
         );
     }
diff --git a/crates/data-avalanche-config/src/units.rs b/crates/data-avalanche-config/src/units.rs
index aa8f064..4b5335e 100644
--- a/crates/data-avalanche-config/src/units.rs
+++ b/crates/data-avalanche-config/src/units.rs
@@ -17,8 +17,37 @@ pub struct ByteSizeError(String);
 #[error("{0}")]
 pub struct HostPortError(String);
 
-/// Parses a `humantime` duration (`200ms`, `5s`, `1h30m`, `30d`). A bare integer is not a duration
-/// (§4.1), except `0`, which `schema_evolution.rescan_interval` uses to mean "disabled".
+/// A duration's units (config §4.1), each with its spellings and its length in nanoseconds. A month
+/// is 30.44 days and a year 365.25 days, as `humantime` reads them, which the grammar keeps.
+const DURATION_UNITS: [(&[&str], u128); 10] = [
+    (&["ns", "nsec", "nanos"], 1),
+    (&["us", "µs", "usec"], 1_000),
+    (&["ms", "msec", "millis"], 1_000_000),
+    (&["s", "sec", "secs", "second", "seconds"], NANOS_PER_SEC),
+    (
+        &["m", "min", "mins", "minute", "minutes"],
+        60 * NANOS_PER_SEC,
+    ),
+    (&["h", "hr", "hrs", "hour", "hours"], 3_600 * NANOS_PER_SEC),
+    (&["d", "day", "days"], 86_400 * NANOS_PER_SEC),
+    (
+        &["w", "wk", "wks", "week", "weeks"],
+        604_800 * NANOS_PER_SEC,
+    ),
+    (&["M", "month", "months"], 2_630_016 * NANOS_PER_SEC),
+    (
+        &["y", "yr", "yrs", "year", "years"],
+        31_557_600 * NANOS_PER_SEC,
+    ),
+];
+
+const NANOS_PER_SEC: u128 = 1_000_000_000;
+
+/// Parses a duration (config §4.1): one or more terms, each a number and its unit (`200ms`, `5s`,
+/// `1h30m`, `1h 30m`, `2.5s`, `30d`), which add up. A number may have a fraction, which must come
+/// to a whole number of nanoseconds; spaces may separate the terms, and a number from its unit. A
+/// bare integer is not a duration, except `0`, which `schema_evolution.rescan_interval` uses to
+/// mean "disabled".
 pub(crate) fn parse_duration(text: &str) -> Result<Duration, String> {
     if text == "0" {
         return Ok(Duration::ZERO);
@@ -26,12 +55,95 @@ pub(crate) fn parse_duration(text: &str) -> Result<Duration, String> {
     if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
         return Err(format!("{text:?} has no unit; write e.g. \"{text}s\""));
     }
-    humantime::parse_duration(text).map_err(|e| format!("{text:?} is not a duration: {e}"))
+    let not = |why: &str| format!("{text:?} is not a duration: {why}");
+    let mut rest = text.trim_start();
+    if rest.is_empty() {
+        return Err(not("it is empty"));
+    }
+    let mut total: u128 = 0;
+    while !rest.is_empty() {
+        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
+        if digits == 0 {
+            return Err(not("expected a number"));
+        }
+        let (whole, after) = rest.split_at(digits);
+        let (fraction, after) = match after.strip_prefix('.') {
+            Some(f) => {
+                let n = f.bytes().take_while(u8::is_ascii_digit).count();
+                if n == 0 {
+                    return Err(not("expected digits after the point"));
+                }
+                f.split_at(n)
+            }
+            None => ("", after),
+        };
+        let after = after.trim_start();
+        let letters = after
+            .char_indices()
+            .find(|(_, c)| !(c.is_ascii_alphabetic() || *c == 'µ'))
+            .map_or(after.len(), |(i, _)| i);
+        let (unit, after) = after.split_at(letters);
+        let Some((_, nanos)) = DURATION_UNITS
+            .iter()
+            .find(|(names, _)| names.contains(&unit))
+        else {
+            return Err(if unit.is_empty() {
+                not("a number needs a unit, e.g. 10s or 200ms")
+            } else {
+                not(&format!(
+                    "unknown unit {unit:?}; use ns, us, ms, s, m, h, d, w, M or y"
+                ))
+            });
+        };
+        let too_large = || not("it is too large");
+        let whole: u128 = whole.parse().map_err(|_| too_large())?;
+        let mut term = whole.checked_mul(*nanos).ok_or_else(too_large)?;
+        if !fraction.is_empty() {
+            let scale = 10u128
+                .checked_pow(fraction.len() as u32)
+                .ok_or_else(too_large)?;
+            let part: u128 = fraction.parse().map_err(|_| too_large())?;
+            let scaled = part.checked_mul(*nanos).ok_or_else(too_large)?;
+            if scaled % scale != 0 {
+                return Err(not("its fraction is finer than a nanosecond"));
+            }
+            term = term.checked_add(scaled / scale).ok_or_else(too_large)?;
+        }
+        total = total.checked_add(term).ok_or_else(too_large)?;
+        rest = after.trim_start();
+    }
+    let secs = u64::try_from(total / NANOS_PER_SEC).map_err(|_| not("it is too large"))?;
+    Ok(Duration::new(secs, (total % NANOS_PER_SEC) as u32))
 }
 
-/// `humantime` text form of a duration (`15s`, `1h 30m`), for messages and the reload diff.
+/// The text form of a duration (`15s`, `1h 30m`, `2days 3h`, `1s 500ms`), for messages, the reload
+/// diff and the resolved config; [`parse_duration`] reads it back to the same value.
 pub(crate) fn format_duration(d: Duration) -> String {
-    humantime::format_duration(d).to_string()
+    if d.is_zero() {
+        return "0s".to_owned();
+    }
+    let secs = d.as_secs();
+    let nanos = d.subsec_nanos();
+    let days = secs / 86_400;
+    let mut parts = Vec::new();
+    match days {
+        0 => {}
+        1 => parts.push("1day".to_owned()),
+        n => parts.push(format!("{n}days")),
+    }
+    for (value, unit) in [
+        (secs / 3_600 % 24, "h"),
+        (secs / 60 % 60, "m"),
+        (secs % 60, "s"),
+        (u64::from(nanos / 1_000_000), "ms"),
+        (u64::from(nanos / 1_000 % 1_000), "us"),
+        (u64::from(nanos % 1_000), "ns"),
+    ] {
+        if value > 0 {
+            parts.push(format!("{value}{unit}"));
+        }
+    }
+    parts.join(" ")
 }
 
 /// `#[serde(serialize_with = "crate::units::ser_duration")]`: a duration serializes as its text form.
diff --git a/docs/src/content/docs/configuration/overview.md b/docs/src/content/docs/configuration/overview.md
index 05f1791..da6fc5c 100644
--- a/docs/src/content/docs/configuration/overview.md
+++ b/docs/src/content/docs/configuration/overview.md
@@ -92,7 +92,9 @@ reload or start brought it (see
 
 ## Values
 
-- **Durations** are `humantime` strings: `200ms`, `30s`, `1h30m`, `30d`.
+- **Durations** are a number and a unit, or several added up: `200ms`, `30s`, `1h30m`, `1h 30m`,
+  `1.5h`, `30d`. The units are `ns`, `us`, `ms`, `s`, `m`, `h`, `d`, `w`, `M` (30.44 days) and `y`
+  (365.25 days), or their names (`sec`, `minutes`, `hours`, `days`, …).
 - **Byte sizes** take units, `512MiB` (binary) or `512MB` (decimal), or a bare number of bytes.
 - **`${VAR}`** in any string is replaced by the environment variable, whole or in part
   (`bucket: ${ACCOUNT}-lake`). An unset variable is an error (V-063); `${VAR:-text}` gives a
```

- [ ] **Step 4: Run the tests and the gates**

```bash
cargo test -p data-avalanche-config
cargo xtask docs --check
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

Expected: the config's tests pass (188), the workspace's (1882); the generated reference unchanged; the gates clean.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/data-avalanche-config docs/src/content/docs/configuration/overview.md
git commit -m "feat(config): the durations' grammar is ours, as humantime 2.4 read it (DA-DEP-6)"
```

### Task 2: MySQL's calendar on jiff

**Files:**
- Modify: `crates/data-avalanche-source-mysql/src/value.rs` (`EPOCH`, `after_epoch`, the clock's
  and the date's conversions, a test), `crates/data-avalanche-source-mysql/src/snapshot.rs`
  (`clock_param`, a test), `crates/data-avalanche-source-mysql/Cargo.toml`, `Cargo.toml`

**Interfaces:**
- Consumes: nothing new.
- Produces: `jiff` as a workspace dependency (`jiff.workspace = true`);
  `pub(crate) fn after_epoch(d: SignedDuration) -> Option<civil::DateTime>` in `value.rs`.

- [ ] **Step 1: Write the tests**

```diff
diff --git a/crates/data-avalanche-source-mysql/src/snapshot.rs b/crates/data-avalanche-source-mysql/src/snapshot.rs
index 492f40c..28d2fce 100644
--- a/crates/data-avalanche-source-mysql/src/snapshot.rs
+++ b/crates/data-avalanche-source-mysql/src/snapshot.rs
@@ -520,6 +520,20 @@ mod tests {
 
     /// An ENUM or SET key's members moved, not appended, are a change under the snapshot
     /// (DA-SNAP-14).
+    /// A key at either end of MySQL's calendar is a parameter, though the last day is past the
+    /// last `jiff::Timestamp`.
+    #[test]
+    fn a_key_at_the_ends_of_the_calendar_is_a_parameter() {
+        assert_eq!(
+            clock_param(253_402_300_799_999_999),
+            Some(Value::Date(9999, 12, 31, 23, 59, 59, 999_999))
+        );
+        assert_eq!(
+            clock_param(-354_285 * 86_400_000_000),
+            Some(Value::Date(1000, 1, 1, 0, 0, 0, 0))
+        );
+    }
+
     #[test]
     fn an_enum_key_s_moved_members_are_seen() {
         let c = |t: &str| CatalogColumn {
diff --git a/crates/data-avalanche-source-mysql/src/value.rs b/crates/data-avalanche-source-mysql/src/value.rs
index 991fb6d..2a851ed 100644
--- a/crates/data-avalanche-source-mysql/src/value.rs
+++ b/crates/data-avalanche-source-mysql/src/value.rs
@@ -998,6 +998,28 @@ mod tests {
         );
     }
 
+    /// MySQL's dates run from 1000-01-01 to 9999-12-31, past the last `jiff::Timestamp`
+    /// (9999-12-30T22:00Z): the calendar's own arithmetic reads both ends.
+    #[test]
+    fn dates_at_the_ends_of_the_calendar() {
+        for (v, want) in [
+            (Value::Date(9999, 12, 31, 0, 0, 0, 0), 2_932_896),
+            (Value::Date(1000, 1, 1, 0, 0, 0, 0), -354_285),
+        ] {
+            both(&Decode::Date, v.clone(), v, ColumnValue::Date(want));
+        }
+        let last = Value::Date(9999, 12, 31, 23, 59, 59, 999_999);
+        both(
+            &Decode::DateTime { fsp: 6 },
+            last.clone(),
+            last,
+            ColumnValue::Timestamp {
+                micros: 253_402_300_799_999_999,
+                with_tz: false,
+            },
+        );
+    }
+
     #[test]
     fn all_zero_dates_are_null_and_invalid_dates_halt() {
         let zero_dt = Value::Date(0, 0, 0, 0, 0, 0, 0);
```

- [ ] **Step 2: Run them**

```bash
cargo test -p data-avalanche-source-mysql --lib ends_of_the_calendar
```

Expected: PASS (2 passed). chrono's calendar spans MySQL's, so these tests pin what Step 3 must keep: a conversion through a `jiff::Timestamp` refuses 9999-12-31 (D-M17c.4).

- [ ] **Step 3: Move the conversions to `jiff::civil`**

```diff
diff --git a/Cargo.toml b/Cargo.toml
index c264160..bbe30b8 100644
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -33,6 +33,7 @@ thiserror = "2"
 serde = { version = "1", features = ["derive"] }
 serde_json = { version = "1", features = ["arbitrary_precision"] }
 chrono = { version = "0.4", default-features = false, features = ["std", "serde"] }
+jiff = { version = "1.1", default-features = false, features = ["std", "serde", "perf-inline"] }
 uuid = { version = "1", features = ["serde", "v4", "v7"] }
 proptest = "1"
 tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
diff --git a/crates/data-avalanche-source-mysql/Cargo.toml b/crates/data-avalanche-source-mysql/Cargo.toml
index 91fde54..39325d0 100644
--- a/crates/data-avalanche-source-mysql/Cargo.toml
+++ b/crates/data-avalanche-source-mysql/Cargo.toml
@@ -11,7 +11,7 @@ workspace = true
 
 [dependencies]
 async-trait.workspace = true
-chrono.workspace = true
+jiff.workspace = true
 data-avalanche-config.workspace = true
 data-avalanche-core.workspace = true
 flate2.workspace = true
diff --git a/crates/data-avalanche-source-mysql/src/snapshot.rs b/crates/data-avalanche-source-mysql/src/snapshot.rs
index 28d2fce..d7088ac 100644
--- a/crates/data-avalanche-source-mysql/src/snapshot.rs
+++ b/crates/data-avalanche-source-mysql/src/snapshot.rs
@@ -17,7 +17,6 @@
 //! [`data_avalanche_core::ChunkVisibility`]: the pipeline orders it against the stream by the
 //! window rule (Data-Flow, snapshot step c).
 
-use chrono::{Datelike, Timelike};
 use data_avalanche_config::column_override;
 use data_avalanche_core::{
     Chunk, ColumnValue, HaltReason, KeysetCursor, Row, SourceError, TableRef, TableSchema,
@@ -189,7 +188,7 @@ fn integer_param(n: i128) -> Value {
 
 /// A date and time as a parameter. `micros` counts from 1970-01-01 00:00.
 fn clock_param(micros: i64) -> Option<Value> {
-    let t = chrono::DateTime::from_timestamp_micros(micros)?.naive_utc();
+    let t = value::after_epoch(jiff::SignedDuration::from_micros(micros))?;
     Some(Value::Date(
         u16::try_from(t.year()).ok()?,
         t.month() as u8,
@@ -197,7 +196,7 @@ fn clock_param(micros: i64) -> Option<Value> {
         t.hour() as u8,
         t.minute() as u8,
         t.second() as u8,
-        t.nanosecond() / 1000,
+        (t.subsec_nanosecond() / 1000) as u32,
     ))
 }
 
diff --git a/crates/data-avalanche-source-mysql/src/value.rs b/crates/data-avalanche-source-mysql/src/value.rs
index 2a851ed..071a774 100644
--- a/crates/data-avalanche-source-mysql/src/value.rs
+++ b/crates/data-avalanche-source-mysql/src/value.rs
@@ -8,8 +8,9 @@
 
 use std::net::Ipv4Addr;
 
-use chrono::{DateTime, NaiveDate};
 use data_avalanche_core::{ColumnValue, ColumnValueType, Decimal, DecimalError, HaltReason};
+use jiff::SignedDuration;
+use jiff::civil::{self, Date};
 use mysql_async::Value;
 use mysql_async::binlog::value::BinlogValue;
 
@@ -308,8 +309,8 @@ fn epoch(text: &str) -> Result<Raw, ValueError> {
         return Err(invalid());
     }
     let us: u32 = format!("{frac:0<6}").parse().map_err(|_| invalid())?;
-    let t = DateTime::from_timestamp(secs, us * 1000).ok_or_else(invalid)?;
-    use chrono::{Datelike, Timelike};
+    let ns = i32::try_from(us * 1000).map_err(|_| invalid())?;
+    let t = after_epoch(SignedDuration::new(secs, ns)).ok_or_else(invalid)?;
     Ok(Raw::Clock {
         y: t.year() as u16,
         mo: t.month() as u8,
@@ -321,6 +322,15 @@ fn epoch(text: &str) -> Result<Raw, ValueError> {
     })
 }
 
+/// 1970-01-01 00:00, where MySQL's epoch counts and our dates' day count starts.
+const EPOCH: civil::DateTime = civil::datetime(1970, 1, 1, 0, 0, 0, 0);
+
+/// The date and time `d` after [`EPOCH`], by the calendar's own arithmetic: a
+/// `jiff::Timestamp` ends at 9999-12-30T22:00Z, short of MySQL's last DATETIME.
+pub(crate) fn after_epoch(d: SignedDuration) -> Option<civil::DateTime> {
+    EPOCH.checked_add(d).ok()
+}
+
 /// The value of `input` as `d` reads it, before it becomes a `ColumnValue` or text.
 fn raw(d: &Decode, input: Input<'_>) -> Result<Raw, ValueError> {
     let v = match input {
@@ -541,11 +551,13 @@ fn instant(d: &Decode, raw: &Raw) -> Result<Option<(i32, i64)>, ValueError> {
         return Ok(None);
     }
     let invalid = || ValueError::InvalidDate { raw: text(d, raw) };
-    let date =
-        NaiveDate::from_ymd_opt(i32::from(y), u32::from(mo), u32::from(day)).ok_or_else(invalid)?;
-    let days = date
-        .signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).expect("the epoch"))
-        .num_days() as i32;
+    let date = Date::new(
+        i16::try_from(y).map_err(|_| invalid())?,
+        i8::try_from(mo).map_err(|_| invalid())?,
+        i8::try_from(day).map_err(|_| invalid())?,
+    )
+    .map_err(|_| invalid())?;
+    let days = (date.duration_since(EPOCH.date()).as_hours() / 24) as i32;
     let micros = i64::from(days) * 86_400_000_000
         + (i64::from(h) * 3600 + i64::from(mi) * 60 + i64::from(s)) * 1_000_000
         + i64::from(us);
```

- [ ] **Step 4: Run the tests, the live suite and the gates**

```bash
cargo test -p data-avalanche-source-mysql
DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-mysql
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

Expected: the MySQL source's tests pass (169; with the emulators too, 165 passed, the four TLS tests skipped), the workspace's (1884); the gates clean.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/data-avalanche-source-mysql
git commit -m "feat(source-mysql): dates and times through jiff's calendar, to 9999-12-31 (DA-DEP-6)"
```

### Task 3: Our times on jiff

**Files:**
- Modify: every `crates/*` file that names chrono (54 files: the state documents and
  keys, the worker's, the controller's, the API's and the binary's times, their tests),
  their crates' `Cargo.toml`, `Cargo.toml`, `crates/data-avalanche-core/src/value.rs` (a comment),
  `doc/v1.1/README.md` (the 1.1.1 release notes)

**Interfaces:**
- Consumes: `jiff` (Task 2).
- Produces: every public time of ours is a `jiff::Timestamp` (`LeaseDoc::acquired_at`,
  `EventDoc::at`, `ChartChunk::hour`, `WorkerStatus::caught_up_at`, …) and every span a
  `jiff::SignedDuration`; `hour_of(Timestamp) -> Timestamp`, `chart_key(&ChartScope, Timestamp,
  &str)`, `event_key(Timestamp, u64, &str)` keep their names and their output.

- [ ] **Step 1: Write the failing tests**

```diff
diff --git a/crates/data-avalanche-state/src/events.rs b/crates/data-avalanche-state/src/events.rs
index 17aadfb..932525b 100644
--- a/crates/data-avalanche-state/src/events.rs
+++ b/crates/data-avalanche-state/src/events.rs
@@ -363,6 +363,12 @@ mod tests {
     fn a_key_orders_by_time_and_names_the_day() {
         let k = event_key(at(14, 13, 55), 7, "node/b");
         assert_eq!(k, "events/2026-11-14/135500.000000Z-000007-node%2Fb.json");
+        // Microseconds, a nanosecond fraction cut off, as 1.1.0 named them.
+        let fine = at(14, 13, 55) + SignedDuration::from_nanos(123_456_789);
+        assert_eq!(
+            event_key(fine, 7, "n"),
+            "events/2026-11-14/135500.123456Z-000007-n.json"
+        );
         assert!(event_key(at(14, 9, 0), 0, "z") < event_key(at(14, 10, 0), 0, "a"));
         assert!(event_key(at(13, 23, 59), 9, "z") < event_key(at(14, 0, 0), 0, "a"));
     }
diff --git a/crates/data-avalanche-state/src/lease.rs b/crates/data-avalanche-state/src/lease.rs
index c4a8ee9..af5eac0 100644
--- a/crates/data-avalanche-state/src/lease.rs
+++ b/crates/data-avalanche-state/src/lease.rs
@@ -310,6 +310,7 @@ mod tests {
 
     use chrono::TimeZone;
     use data_avalanche_storage::ObjectStoreVersioned;
+    use jiff::SignedDuration;
     use object_store::memory::InMemory;
 
     use super::*;
@@ -340,6 +341,22 @@ mod tests {
         }
     }
 
+    /// A lease's times are RFC 3339 in UTC: a document 1.1.0 wrote (its fractions in groups of
+    /// three digits, or an offset of `+00:00`) reads back; one written now carries only the digits
+    /// it needs, which 1.1.0 reads too (an upgrade, a rollback).
+    #[test]
+    fn lease_times_read_and_write_as_rfc_3339() {
+        let written = r#"{"pipeline_id":"p","holder_node_id":"n","holder_incarnation":1,
+            "owner_epoch":2,"acquired_at":"2026-09-28T10:00:00.120Z",
+            "renewed_at":"2026-09-28T10:00:05+00:00","lease_duration_ms":30000,"released":false}"#;
+        let doc: LeaseDoc = serde_json::from_str(written).unwrap();
+        assert_eq!(doc.acquired_at, t(0) + SignedDuration::from_millis(120));
+        assert_eq!(doc.renewed_at, t(5));
+        let out = serde_json::to_value(&doc).unwrap();
+        assert_eq!(out["acquired_at"], "2026-09-28T10:00:00.12Z");
+        assert_eq!(out["renewed_at"], "2026-09-28T10:00:05Z");
+    }
+
     #[tokio::test]
     async fn acquire_on_absent_creates_epoch_1() {
         let l = leases();
```

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche-state --lib
```

Expected: FAIL to compile: `unresolved import jiff` (`lease.rs`) and `cannot find type SignedDuration` (`events.rs`); the state crate doesn't depend on `jiff` yet.

- [ ] **Step 3: Move every time to `jiff`**

The substitutions, everywhere chrono was:

| chrono | jiff |
|---|---|
| `DateTime<Utc>`, `Utc::now()` | `Timestamp`, `Timestamp::now()` |
| `chrono::Duration` / `TimeDelta`, `::seconds`, `::milliseconds`, `::hours`, `::days(n)` | `SignedDuration`, `::from_secs`, `::from_millis`, `::from_hours`, `::from_hours(24 * n)` |
| `Duration::from_std(d)`, `d.to_std()` | `SignedDuration::try_from(d)`, `std::time::Duration::try_from(d)` |
| `.timestamp()`, `_millis()`, `_micros()`; `num_seconds()`, `num_milliseconds()` | `.as_second()`, `as_millisecond()`, `as_microsecond()`; `as_secs()`, `as_millis()` |
| `DateTime::from_timestamp(s, 0)`, `from_timestamp_millis` | `Timestamp::from_second(s).ok()`, `from_millisecond(ms).ok()` |
| `t.format(…)`, `to_rfc3339_opts(Secs, true)` | `t.strftime(…)`, `t.strftime("%Y-%m-%dT%H:%M:%SZ")` |
| `DateTime::parse_from_rfc3339(s)` + `with_timezone(&Utc)` | `s.parse::<Timestamp>()` |
| `NaiveDate`, `date_naive()`, `succ_opt()`, `and_hms_opt` | `civil::Date`, `Offset::UTC.to_datetime(t).date()`, `tomorrow()`, `civil::Time::new` |
| `Utc.with_ymd_and_hms(…)` (tests) | `Offset::UTC.to_timestamp(civil::datetime(…, 0))` |

The state crate: its documents' times, the events' and charts' keys and days:

```diff
diff --git a/crates/data-avalanche-state/Cargo.toml b/crates/data-avalanche-state/Cargo.toml
index 9c58f49..bf44ae7 100644
--- a/crates/data-avalanche-state/Cargo.toml
+++ b/crates/data-avalanche-state/Cargo.toml
@@ -12,7 +12,7 @@ workspace = true
 [dependencies]
 blake3.workspace = true
 bytes.workspace = true
-chrono.workspace = true
+jiff.workspace = true
 data-avalanche-core.workspace = true
 data-avalanche-storage.workspace = true
 futures-util.workspace = true
diff --git a/crates/data-avalanche-state/src/anchor.rs b/crates/data-avalanche-state/src/anchor.rs
index b30b442..db0e660 100644
--- a/crates/data-avalanche-state/src/anchor.rs
+++ b/crates/data-avalanche-state/src/anchor.rs
@@ -5,7 +5,7 @@
 
 use std::fmt;
 
-use chrono::{DateTime, Utc};
+use jiff::Timestamp;
 use serde::{Deserialize, Deserializer, Serialize, Serializer};
 
 use crate::doc::{CREATE_ATTEMPTS, DocStore, Document, StateError};
@@ -31,7 +31,7 @@ pub struct AnchorDoc {
     #[serde(serialize_with = "hex_out", deserialize_with = "hex_in")]
     pub fingerprint_key: [u8; 32],
     pub established_by: String,
-    pub established_at: DateTime<Utc>,
+    pub established_at: Timestamp,
 }
 
 impl Document for AnchorDoc {
@@ -120,7 +120,6 @@ mod tests {
     use std::sync::Arc;
 
     use bytes::Bytes;
-    use chrono::TimeZone;
     use data_avalanche_storage::ObjectStoreVersioned;
     use object_store::memory::InMemory;
 
@@ -140,7 +139,9 @@ mod tests {
             hash_algo: HashAlgo::Xxh3,
             fingerprint_key: [key_byte; 32],
             established_by: node.into(),
-            established_at: Utc.with_ymd_and_hms(2026, 9, 28, 10, 0, 0).unwrap(),
+            established_at: jiff::tz::Offset::UTC
+                .to_timestamp(jiff::civil::datetime(2026, 9, 28, 10, 0, 0, 0))
+                .unwrap(),
         }
     }
 
diff --git a/crates/data-avalanche-state/src/charts.rs b/crates/data-avalanche-state/src/charts.rs
index 33d890f..cec833b 100644
--- a/crates/data-avalanche-state/src/charts.rs
+++ b/crates/data-avalanche-state/src/charts.rs
@@ -9,9 +9,11 @@ use std::collections::BTreeMap;
 use std::sync::{Arc, Mutex};
 use std::time::Duration;
 
-use chrono::{DateTime, NaiveDate, TimeDelta, Timelike, Utc};
 use data_avalanche_storage::escape_segment;
 use futures_util::{StreamExt, TryStreamExt, stream};
+use jiff::civil::{Date, Time};
+use jiff::tz::Offset;
+use jiff::{SignedDuration, Timestamp};
 use serde::{Deserialize, Serialize};
 
 use crate::{DocStore, Document, StateError};
@@ -142,20 +144,18 @@ impl ChartScope {
 }
 
 /// The start of the hour `at` falls in.
-pub fn hour_of(at: DateTime<Utc>) -> DateTime<Utc> {
-    at.with_nanosecond(0)
-        .and_then(|t| t.with_second(0))
-        .and_then(|t| t.with_minute(0))
+pub fn hour_of(at: Timestamp) -> Timestamp {
+    Timestamp::from_second(at.as_second().div_euclid(3_600) * 3_600)
         .expect("an hour's start exists")
 }
 
 /// The object of `scope`'s hour `hour` as `writer` writes it.
-pub fn chart_key(scope: &ChartScope, hour: DateTime<Utc>, writer: &str) -> String {
+pub fn chart_key(scope: &ChartScope, hour: Timestamp, writer: &str) -> String {
     format!(
         "{CHARTS_PREFIX}/{}/{}/{}-{}.json",
-        hour.format("%Y-%m-%d"),
+        hour.strftime("%Y-%m-%d"),
         scope.path(),
-        hour.format("%H"),
+        hour.strftime("%H"),
         escape_segment(writer)
     )
 }
@@ -191,7 +191,7 @@ impl Points {
 pub struct ChartChunk {
     pub scope: ChartScope,
     /// The hour's start.
-    pub hour: DateTime<Utc>,
+    pub hour: Timestamp,
     /// The lease term (`e<epoch>`) or the process (`i<incarnation>`) that sampled it.
     pub writer: String,
     /// The scope's own series, by name.
@@ -208,7 +208,7 @@ impl Document for ChartChunk {
 }
 
 impl ChartChunk {
-    pub fn new(scope: ChartScope, hour: DateTime<Utc>, writer: &str) -> Self {
+    pub fn new(scope: ChartScope, hour: Timestamp, writer: &str) -> Self {
         Self {
             scope,
             hour,
@@ -267,9 +267,9 @@ impl Charts {
     pub async fn read(
         &self,
         scope: &ChartScope,
-        since: DateTime<Utc>,
-        until: DateTime<Utc>,
-        now: DateTime<Utc>,
+        since: Timestamp,
+        until: Timestamp,
+        now: Timestamp,
     ) -> Result<Vec<Arc<ChartChunk>>, StateError> {
         if since >= until {
             return Ok(Vec::new());
@@ -277,31 +277,33 @@ impl Charts {
         let store = self.docs.store();
         let path = scope.path();
         let mut keys = Vec::new();
-        let mut day = hour_of(since).date_naive();
-        let last = (until - TimeDelta::microseconds(1)).date_naive();
+        let mut day = Offset::UTC.to_datetime(hour_of(since)).date();
+        let last = Offset::UTC
+            .to_datetime(until - SignedDuration::from_micros(1))
+            .date();
         while day <= last {
-            let folder = format!("{CHARTS_PREFIX}/{}/{path}", day.format("%Y-%m-%d"));
+            let folder = format!("{CHARTS_PREFIX}/{}/{path}", day.strftime("%Y-%m-%d"));
             for key in store.list(&folder).await? {
                 let hour = key
                     .strip_prefix(&format!("{folder}/"))
                     .and_then(|name| name.get(..2))
-                    .and_then(|h| h.parse::<u32>().ok())
-                    .and_then(|h| day.and_hms_opt(h, 0, 0))
-                    .map(|t| t.and_utc());
+                    .and_then(|h| h.parse::<i8>().ok())
+                    .and_then(|h| Time::new(h, 0, 0, 0).ok())
+                    .and_then(|t| Offset::UTC.to_timestamp(day.to_datetime(t)).ok());
                 if let Some(hour) = hour
                     && key.ends_with(".json")
                     && hour < until
-                    && hour + TimeDelta::hours(1) > since
+                    && hour + SignedDuration::from_hours(1) > since
                 {
                     keys.push((hour, key));
                 }
             }
-            day = day.succ_opt().expect("a next day");
+            day = day.tomorrow().expect("a next day");
         }
-        let closed_before = now - TimeDelta::from_std(CLOSED_AFTER).expect("minutes");
+        let closed_before = now - SignedDuration::try_from(CLOSED_AFTER).expect("minutes");
         let read: Vec<Option<Arc<ChartChunk>>> = stream::iter(keys)
             .map(|(hour, key)| async move {
-                let kept = hour + TimeDelta::hours(1) <= closed_before;
+                let kept = hour + SignedDuration::from_hours(1) <= closed_before;
                 if kept && let Some(c) = self.closed.lock().expect("unpoisoned").get(&key) {
                     return Ok(Some(Arc::clone(c)));
                 }
@@ -338,22 +340,18 @@ impl Charts {
     ///
     /// # Errors
     /// A storage failure; what was deleted before it stays deleted.
-    pub async fn prune(
-        &self,
-        retention: Duration,
-        now: DateTime<Utc>,
-    ) -> Result<usize, StateError> {
-        let Some(cutoff) = TimeDelta::from_std(retention)
+    pub async fn prune(&self, retention: Duration, now: Timestamp) -> Result<usize, StateError> {
+        let Some(cutoff) = SignedDuration::try_from(retention)
             .ok()
-            .and_then(|r| now.checked_sub_signed(r))
+            .and_then(|r| now.checked_sub(r).ok())
         else {
             return Ok(0);
         };
-        let keep_from = cutoff.format("%Y-%m-%d").to_string();
+        let keep_from = cutoff.strftime("%Y-%m-%d").to_string();
         let store = self.docs.store();
         let mut deleted = 0;
         for day in store.folders(CHARTS_PREFIX).await? {
-            if day.parse::<NaiveDate>().is_err() || day >= keep_from {
+            if day.parse::<Date>().is_err() || day >= keep_from {
                 continue;
             }
             let keys = store.list(&format!("{CHARTS_PREFIX}/{day}")).await?;
@@ -366,7 +364,6 @@ impl Charts {
 
 #[cfg(test)]
 mod tests {
-    use chrono::TimeZone;
     use data_avalanche_storage::{ObjectStoreVersioned, VersionedStore};
     use object_store::memory::InMemory;
 
@@ -378,11 +375,13 @@ mod tests {
         (Charts::new(DocStore::new(Arc::clone(&store))), store)
     }
 
-    fn at(d: u32, h: u32, m: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 11, d, h, m, 0).unwrap()
+    fn at(d: i8, h: i8, m: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 11, d, h, m, 0, 0))
+            .unwrap()
     }
 
-    fn chunk(scope: &ChartScope, hour: DateTime<Utc>, writer: &str, v: f64) -> ChartChunk {
+    fn chunk(scope: &ChartScope, hour: Timestamp, writer: &str, v: f64) -> ChartChunk {
         let mut c = ChartChunk::new(scope.clone(), hour, writer);
         c.series
             .entry("lag_seconds".into())
@@ -425,7 +424,7 @@ mod tests {
             .read(&p, at(17, 23, 30), at(18, 1, 0), at(18, 3, 0))
             .await
             .unwrap();
-        let got: Vec<(DateTime<Utc>, &str)> =
+        let got: Vec<(Timestamp, &str)> =
             read.iter().map(|c| (c.hour, c.writer.as_str())).collect();
         assert_eq!(
             got,
diff --git a/crates/data-avalanche-state/src/events.rs b/crates/data-avalanche-state/src/events.rs
index 932525b..a313582 100644
--- a/crates/data-avalanche-state/src/events.rs
+++ b/crates/data-avalanche-state/src/events.rs
@@ -7,9 +7,10 @@ use std::collections::BTreeMap;
 use std::sync::atomic::{AtomicU64, Ordering};
 use std::time::Duration;
 
-use chrono::{DateTime, NaiveDate, Utc};
 use data_avalanche_storage::{StoreError, escape_segment};
 use futures_util::{StreamExt, TryStreamExt, stream};
+use jiff::civil::Date;
+use jiff::{SignedDuration, Timestamp};
 use serde::{Deserialize, Serialize};
 
 use crate::{DocStore, Document, StateError};
@@ -52,7 +53,7 @@ pub struct Actor {
 #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
 #[serde(deny_unknown_fields)]
 pub struct EventDoc {
-    pub at: DateTime<Utc>,
+    pub at: Timestamp,
     /// Dotted, the family first: `action.pipeline.pause`, `lease.takeover`, `table.halted`.
     pub kind: String,
     pub severity: EventSeverity,
@@ -85,7 +86,7 @@ impl Document for EventDoc {
 impl EventDoc {
     /// An event at `at`, recorded by `node`, with nothing else set.
     pub fn new(
-        at: DateTime<Utc>,
+        at: Timestamp,
         node: &str,
         kind: &str,
         severity: EventSeverity,
@@ -120,9 +121,9 @@ impl EventDoc {
 #[derive(Debug, Clone, Default, PartialEq, Eq)]
 pub struct EventQuery {
     /// Events at or after.
-    pub since: Option<DateTime<Utc>>,
+    pub since: Option<Timestamp>,
     /// Events before.
-    pub until: Option<DateTime<Utc>>,
+    pub until: Option<Timestamp>,
     /// Kinds, each a whole kind or a family: `action` matches `action.pipeline.pause`.
     pub kinds: Vec<String>,
     /// A pipeline id, or an object's name.
@@ -149,11 +150,11 @@ pub struct EventPage {
 }
 
 /// The key of an event at `at`: `events/<day>/<HHMMSS.ffffff>Z-<seq>-<node>.json`.
-pub fn event_key(at: DateTime<Utc>, seq: u64, node: &str) -> String {
+pub fn event_key(at: Timestamp, seq: u64, node: &str) -> String {
     format!(
         "{EVENTS_PREFIX}/{}/{}Z-{seq:06}-{}.json",
-        at.format("%Y-%m-%d"),
-        at.format("%H%M%S%.6f"),
+        at.strftime("%Y-%m-%d"),
+        at.strftime("%H%M%S%.6f"),
         escape_segment(node),
     )
 }
@@ -208,10 +209,10 @@ impl Events {
         };
         let store = self.docs.store();
         let mut days = store.folders(EVENTS_PREFIX).await?;
-        days.retain(|d| d.parse::<NaiveDate>().is_ok());
+        days.retain(|d| d.parse::<Date>().is_ok());
         days.reverse();
-        let first_day = query.until.map(|t| t.format("%Y-%m-%d").to_string());
-        let last_day = query.since.map(|t| t.format("%Y-%m-%d").to_string());
+        let first_day = query.until.map(|t| t.strftime("%Y-%m-%d").to_string());
+        let last_day = query.since.map(|t| t.strftime("%Y-%m-%d").to_string());
         let mut out = Vec::new();
         let mut scanned = 0;
         for day in days {
@@ -276,22 +277,18 @@ impl Events {
     ///
     /// # Errors
     /// A storage failure; what was deleted before it stays deleted.
-    pub async fn prune(
-        &self,
-        retention: Duration,
-        now: DateTime<Utc>,
-    ) -> Result<usize, StateError> {
-        let Some(cutoff) = chrono::Duration::from_std(retention)
+    pub async fn prune(&self, retention: Duration, now: Timestamp) -> Result<usize, StateError> {
+        let Some(cutoff) = SignedDuration::try_from(retention)
             .ok()
-            .and_then(|r| now.checked_sub_signed(r))
+            .and_then(|r| now.checked_sub(r).ok())
         else {
             return Ok(0);
         };
-        let keep_from = cutoff.format("%Y-%m-%d").to_string();
+        let keep_from = cutoff.strftime("%Y-%m-%d").to_string();
         let store = self.docs.store();
         let mut deleted = 0;
         for day in store.folders(EVENTS_PREFIX).await? {
-            if day.parse::<NaiveDate>().is_err() || day >= keep_from {
+            if day.parse::<Date>().is_err() || day >= keep_from {
                 continue;
             }
             let keys = store.list(&format!("{EVENTS_PREFIX}/{day}")).await?;
@@ -331,16 +328,16 @@ fn matches(q: &EventQuery, e: &EventDoc) -> bool {
 
 #[cfg(test)]
 mod tests {
-    use std::sync::Arc;
-
-    use chrono::TimeZone;
     use data_avalanche_storage::{ObjectStoreVersioned, VersionedStore};
     use object_store::memory::InMemory;
+    use std::sync::Arc;
 
     use super::*;
 
-    fn at(day: u32, h: u32, m: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 11, day, h, m, 0).unwrap()
+    fn at(day: i8, h: i8, m: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 11, day, h, m, 0, 0))
+            .unwrap()
     }
 
     fn events() -> (Events, Arc<dyn VersionedStore>) {
@@ -349,7 +346,7 @@ mod tests {
         (Events::new(DocStore::new(Arc::clone(&store))), store)
     }
 
-    fn event(t: DateTime<Utc>, kind: &str, node: &str) -> EventDoc {
+    fn event(t: Timestamp, kind: &str, node: &str) -> EventDoc {
         EventDoc::new(
             t,
             node,
@@ -598,7 +595,7 @@ mod tests {
         ev.record(&wanted).await.unwrap();
         let base = at(14, 0, 0);
         for i in 0..=MAX_SCANNED {
-            let t = base + chrono::Duration::milliseconds(i64::try_from(i).unwrap());
+            let t = base + SignedDuration::from_millis(i64::try_from(i).unwrap());
             ev.record(&event(t, "member.joined", "a")).await.unwrap();
         }
         let q = EventQuery {
diff --git a/crates/data-avalanche-state/src/generation.rs b/crates/data-avalanche-state/src/generation.rs
index e1fcd54..abc06c4 100644
--- a/crates/data-avalanche-state/src/generation.rs
+++ b/crates/data-avalanche-state/src/generation.rs
@@ -3,8 +3,8 @@
 //! the text itself (its own environment and files), so a snapshot holds the raw text, never a
 //! resolved config.
 
-use chrono::{DateTime, Utc};
 use data_avalanche_storage::StoreError;
+use jiff::Timestamp;
 use serde::{Deserialize, Serialize};
 
 use crate::doc::{CREATE_ATTEMPTS, DocStore, Document, StateError, Versioned};
@@ -21,7 +21,7 @@ pub struct GenerationDoc {
     /// `blake3:<64 hex>` of the snapshot text.
     pub hash: String,
     pub written_by: String,
-    pub written_at: DateTime<Utc>,
+    pub written_at: Timestamp,
 }
 
 impl Document for GenerationDoc {
@@ -112,7 +112,7 @@ impl ConfigGenerations {
         &self,
         text: &str,
         node_id: &str,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<(ConfigGeneration, bool), StateError> {
         let mut attempts = 0;
         // The pointer doc this call last tried to create, set when that create returned a race
@@ -168,7 +168,7 @@ impl ConfigGenerations {
         base: &Versioned<GenerationDoc>,
         text: &str,
         node_id: &str,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<ConfigGeneration, StateError> {
         let doc = self
             .write_snapshot(base.doc.generation + 1, text, node_id, now)
@@ -195,7 +195,7 @@ impl ConfigGenerations {
         generation: u64,
         text: &str,
         node_id: &str,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<GenerationDoc, StateError> {
         let hash = config_hash(text);
         let key = config_snapshot_key(generation, &hash);
@@ -244,7 +244,6 @@ mod tests {
     use std::sync::Arc;
 
     use bytes::Bytes;
-    use chrono::TimeZone;
     use data_avalanche_storage::ObjectStoreVersioned;
     use object_store::memory::InMemory;
 
@@ -256,8 +255,10 @@ mod tests {
         ConfigGenerations::new(DocStore::new(Arc::new(store)))
     }
 
-    fn t(s: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 9, 28, 10, 0, s).unwrap()
+    fn t(s: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 9, 28, 10, 0, s, 0))
+            .unwrap()
     }
 
     const V1: &str = "globals:\n  state:\n    bucket: ops\n";
diff --git a/crates/data-avalanche-state/src/history.rs b/crates/data-avalanche-state/src/history.rs
index a0d414f..05d77c1 100644
--- a/crates/data-avalanche-state/src/history.rs
+++ b/crates/data-avalanche-state/src/history.rs
@@ -5,7 +5,7 @@
 
 use std::collections::BTreeMap;
 
-use chrono::{DateTime, Utc};
+use jiff::Timestamp;
 use serde::{Deserialize, Serialize};
 
 use crate::doc::{Document, StateError};
@@ -30,7 +30,7 @@ pub struct GenerationRecord {
     pub hash: String,
     /// The node whose file it is.
     pub node: String,
-    pub at: DateTime<Utc>,
+    pub at: Timestamp,
     /// Who asked for it; none for a bootstrap.
     #[serde(default, skip_serializing_if = "Option::is_none")]
     pub by: Option<Actor>,
@@ -178,18 +178,16 @@ impl ConfigGenerations {
 
 #[cfg(test)]
 mod tests {
-    use std::sync::Arc;
-
-    use chrono::TimeZone;
     use data_avalanche_storage::ObjectStoreVersioned;
     use object_store::memory::InMemory;
+    use std::sync::Arc;
 
     use super::*;
     use crate::DocStore;
     use crate::generation::config_hash;
 
-    fn t(s: i64) -> DateTime<Utc> {
-        Utc.timestamp_opt(1_800_000_000 + s, 0).unwrap()
+    fn t(s: i64) -> Timestamp {
+        Timestamp::from_second(1_800_000_000 + s).unwrap()
     }
 
     fn gens() -> ConfigGenerations {
diff --git a/crates/data-avalanche-state/src/lease.rs b/crates/data-avalanche-state/src/lease.rs
index af5eac0..3a58040 100644
--- a/crates/data-avalanche-state/src/lease.rs
+++ b/crates/data-avalanche-state/src/lease.rs
@@ -5,8 +5,8 @@
 
 use std::time::Duration;
 
-use chrono::{DateTime, Utc};
 use data_avalanche_storage::escape_segment;
+use jiff::Timestamp;
 use serde::{Deserialize, Serialize};
 
 use crate::doc::{CREATE_ATTEMPTS, DocStore, Document, StateError, Versioned};
@@ -21,8 +21,8 @@ pub struct LeaseDoc {
     pub holder_incarnation: u64,
     /// +1 on every acquisition, including over a released tombstone (the app-layer fence, §5.5).
     pub owner_epoch: u64,
-    pub acquired_at: DateTime<Utc>,
-    pub renewed_at: DateTime<Utc>,
+    pub acquired_at: Timestamp,
+    pub renewed_at: Timestamp,
     pub lease_duration_ms: u64,
     pub released: bool,
 }
@@ -101,7 +101,7 @@ impl Leases {
         holder: &Holder,
         epoch: u64,
         lease_duration: Duration,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> LeaseDoc {
         LeaseDoc {
             pipeline_id: pipeline_id.to_owned(),
@@ -128,7 +128,7 @@ impl Leases {
         pipeline_id: &str,
         holder: &Holder,
         lease_duration: Duration,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<Acquired, StateError> {
         let key = lease_key(pipeline_id);
         let mut attempts = 0;
@@ -195,7 +195,7 @@ impl Leases {
     pub async fn renew(
         &self,
         lease: &Versioned<LeaseDoc>,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<Versioned<LeaseDoc>, StateError> {
         let doc = LeaseDoc {
             renewed_at: now,
@@ -233,7 +233,7 @@ impl Leases {
         observed: &Versioned<LeaseDoc>,
         holder: &Holder,
         lease_duration: Duration,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<Versioned<LeaseDoc>, StateError> {
         self.take_over_at(observed, holder, lease_duration, now, 0)
             .await
@@ -250,7 +250,7 @@ impl Leases {
         observed: &Versioned<LeaseDoc>,
         holder: &Holder,
         lease_duration: Duration,
-        now: DateTime<Utc>,
+        now: Timestamp,
         at_least: u64,
     ) -> Result<Versioned<LeaseDoc>, StateError> {
         let Some(epoch) = observed.doc.owner_epoch.checked_add(1) else {
@@ -283,7 +283,7 @@ impl Leases {
     pub async fn release(
         &self,
         lease: &Versioned<LeaseDoc>,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<Versioned<LeaseDoc>, StateError> {
         let doc = LeaseDoc {
             renewed_at: now,
@@ -306,12 +306,10 @@ impl Leases {
 
 #[cfg(test)]
 mod tests {
-    use std::sync::Arc;
-
-    use chrono::TimeZone;
     use data_avalanche_storage::ObjectStoreVersioned;
     use jiff::SignedDuration;
     use object_store::memory::InMemory;
+    use std::sync::Arc;
 
     use super::*;
     use crate::test_support::WriteThenLoseResponse;
@@ -330,8 +328,10 @@ mod tests {
         }
     }
 
-    fn t(s: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 9, 28, 10, 0, s).unwrap()
+    fn t(s: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 9, 28, 10, 0, s, 0))
+            .unwrap()
     }
 
     async fn mine(l: &Leases, id: &str, who: &str) -> Versioned<LeaseDoc> {
diff --git a/crates/data-avalanche-state/src/lifecycle.rs b/crates/data-avalanche-state/src/lifecycle.rs
index e2f29d8..f3e993f 100644
--- a/crates/data-avalanche-state/src/lifecycle.rs
+++ b/crates/data-avalanche-state/src/lifecycle.rs
@@ -4,7 +4,7 @@
 //! writes the status and takes the requests at its poll. The desired-state transitions of
 //! pause, stop and resume are here too.
 
-use chrono::{DateTime, Utc};
+use jiff::Timestamp;
 use serde::{Deserialize, Serialize};
 
 use crate::doc::{Document, MODIFY_ATTEMPTS, StateError, Versioned};
@@ -43,7 +43,7 @@ pub struct StatusDoc {
     pub code: Option<String>,
     /// Sink commits or state writes are failing and being retried (the last error).
     pub degraded: Option<String>,
-    pub written_at: DateTime<Utc>,
+    pub written_at: Timestamp,
 }
 
 impl Document for StatusDoc {
@@ -56,7 +56,7 @@ impl Document for StatusDoc {
 #[serde(deny_unknown_fields)]
 pub struct Request {
     pub id: String,
-    pub at: DateTime<Utc>,
+    pub at: Timestamp,
 }
 
 /// `requests.json`: the last restart and the last flush asked of the pipeline. The owner takes
@@ -209,11 +209,9 @@ impl PipelineDocs {
 
 #[cfg(test)]
 mod tests {
-    use std::sync::Arc;
-
-    use chrono::TimeZone;
     use data_avalanche_storage::ObjectStoreVersioned;
     use object_store::memory::InMemory;
+    use std::sync::Arc;
 
     use super::*;
     use crate::doc::DocStore;
@@ -224,8 +222,10 @@ mod tests {
         PipelineDocs::new(DocStore::new(Arc::new(store)))
     }
 
-    fn t(s: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 10, 23, 10, 0, s).unwrap()
+    fn t(s: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 10, 23, 10, 0, s, 0))
+            .unwrap()
     }
 
     fn request(id: &str) -> Request {
diff --git a/crates/data-avalanche-state/src/removal.rs b/crates/data-avalanche-state/src/removal.rs
index f976d94..0833bab 100644
--- a/crates/data-avalanche-state/src/removal.rs
+++ b/crates/data-avalanche-state/src/removal.rs
@@ -5,8 +5,8 @@
 //! that takes the removed one's place waits until it is done. The store has no delete, so a done
 //! tombstone stays, and a later removal of the same id records it again.
 
-use chrono::{DateTime, Utc};
 use data_avalanche_storage::escape_segment;
+use jiff::Timestamp;
 use serde::{Deserialize, Serialize};
 
 use crate::doc::{DocStore, Document, StateError, Versioned};
@@ -27,9 +27,9 @@ pub struct RemovalDoc {
     /// The last generation that had the pipeline, and its text's hash.
     pub generation: u64,
     pub hash: String,
-    pub removed_at: DateTime<Utc>,
+    pub removed_at: Timestamp,
     /// Set once the source's resources are torn down (`auto_cleanup`) and the lease let go.
-    pub done_at: Option<DateTime<Utc>>,
+    pub done_at: Option<Timestamp>,
     /// How many times the removal was recorded: every [`Removals::record`] raises it, one that
     /// keeps a removal under way too, so that every record changes the document's bytes, and so
     /// its version on every backend (S3's ETag is the body's MD5). A conditional write against a
@@ -136,7 +136,7 @@ impl Removals {
     ///
     /// # Errors
     /// A storage or decode failure.
-    pub async fn done(&self, pipeline_id: &str, now: DateTime<Utc>) -> Result<(), StateError> {
+    pub async fn done(&self, pipeline_id: &str, now: Timestamp) -> Result<(), StateError> {
         let key = removal_key(pipeline_id);
         if self.pending(pipeline_id).await?.is_none() {
             return Ok(());
@@ -164,7 +164,7 @@ impl Removals {
     pub async fn done_if(
         &self,
         read: &Versioned<RemovalDoc>,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<bool, StateError> {
         let doc = RemovalDoc {
             done_at: Some(now),
@@ -184,11 +184,9 @@ impl Removals {
 
 #[cfg(test)]
 mod tests {
-    use std::sync::Arc;
-
-    use chrono::TimeZone;
     use data_avalanche_storage::ObjectStoreVersioned;
     use object_store::memory::InMemory;
+    use std::sync::Arc;
 
     use super::*;
 
@@ -197,8 +195,10 @@ mod tests {
         Removals::new(DocStore::new(Arc::new(store)))
     }
 
-    fn t(s: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 11, 4, 10, 0, s).unwrap()
+    fn t(s: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 11, 4, 10, 0, s, 0))
+            .unwrap()
     }
 
     fn removed(id: &str, generation: u64) -> RemovalDoc {
diff --git a/crates/data-avalanche-state/src/snapshot.rs b/crates/data-avalanche-state/src/snapshot.rs
index fb3ea00..c512111 100644
--- a/crates/data-avalanche-state/src/snapshot.rs
+++ b/crates/data-avalanche-state/src/snapshot.rs
@@ -2,9 +2,9 @@
 //! Snapshot_Resumability §2): one per table, `snapshots/<schema>.<table>.json`, and one per
 //! on-demand job, `snapshots/jobs/<job_id>.json`.
 
-use chrono::{DateTime, Utc};
 use data_avalanche_core::{SourcePosition, TableRef};
 use data_avalanche_storage::escape_segment;
+use jiff::Timestamp;
 use serde::{Deserialize, Serialize};
 
 use crate::doc::{Document, StateError, Versioned};
@@ -56,7 +56,7 @@ pub struct TableSnapshotDoc {
     /// `None` before the first chunk and after completion.
     pub cursor: Option<SnapshotCursor>,
     pub row_count: Option<u64>,
-    pub completed_at: Option<DateTime<Utc>>,
+    pub completed_at: Option<Timestamp>,
 }
 
 impl Document for TableSnapshotDoc {
@@ -113,10 +113,10 @@ pub struct JobTable {
     /// When a start took the table and its copy began. The fields below are written only when
     /// set, as the job's `truncate`.
     #[serde(default, skip_serializing_if = "Option::is_none")]
-    pub started_at: Option<DateTime<Utc>>,
+    pub started_at: Option<Timestamp>,
     /// When it completed, failed or was cancelled.
     #[serde(default, skip_serializing_if = "Option::is_none")]
-    pub ended_at: Option<DateTime<Utc>>,
+    pub ended_at: Option<Timestamp>,
     /// The source's estimate of the table's rows when its copy began, for a progress and an ETA.
     #[serde(default, skip_serializing_if = "Option::is_none")]
     pub estimate: Option<u64>,
@@ -141,7 +141,7 @@ impl JobTable {
     }
 
     /// Ends the table's part of the job as `status`, at `now`, with `error` when it failed.
-    pub fn end(&mut self, status: JobTableStatus, error: Option<String>, now: DateTime<Utc>) {
+    pub fn end(&mut self, status: JobTableStatus, error: Option<String>, now: Timestamp) {
         debug_assert!(status.is_ended(), "{status:?} doesn't end a table");
         self.status = status;
         self.error = error;
@@ -156,7 +156,7 @@ impl JobTable {
 pub struct JobCancel {
     pub by: String,
     pub role: String,
-    pub at: DateTime<Utc>,
+    pub at: Timestamp,
     #[serde(default, skip_serializing_if = "Option::is_none")]
     pub note: Option<String>,
 }
@@ -168,9 +168,9 @@ pub struct SnapshotJobDoc {
     pub job_id: String,
     pub status: JobStatus,
     pub tables: Vec<JobTable>,
-    pub requested_at: DateTime<Utc>,
+    pub requested_at: Timestamp,
     pub requested_by: String,
-    pub finished_at: Option<DateTime<Utc>>,
+    pub finished_at: Option<Timestamp>,
     /// Which tables failed, once the job ended.
     pub error: Option<String>,
     /// Each table's sink table is emptied before its first chunk (DA-SNAP-15, Q-M12-7). Written
@@ -202,7 +202,7 @@ impl SnapshotJobDoc {
         job_id: String,
         tables: Vec<TableRef>,
         requested_by: String,
-        requested_at: DateTime<Utc>,
+        requested_at: Timestamp,
     ) -> Self {
         Self {
             job_id,
@@ -238,7 +238,7 @@ impl SnapshotJobDoc {
     /// Sets the job's status from its tables': queued while every table is, running while one
     /// is queued or running, then cancelled when a table was, else completed or failed, at
     /// `now`. A finished job stays as it ended. True when it changed.
-    pub fn settle(&mut self, now: DateTime<Utc>) -> bool {
+    pub fn settle(&mut self, now: Timestamp) -> bool {
         if self.is_finished() {
             return false;
         }
@@ -503,7 +503,6 @@ mod tests {
     use std::sync::Arc;
 
     use bytes::Bytes;
-    use chrono::TimeZone;
     use data_avalanche_storage::ObjectStoreVersioned;
     use object_store::memory::InMemory;
     use serde_json::json;
@@ -516,8 +515,10 @@ mod tests {
         PipelineDocs::new(DocStore::new(Arc::new(store)))
     }
 
-    fn t(s: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 9, 28, 10, 0, s).unwrap()
+    fn t(s: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 9, 28, 10, 0, s, 0))
+            .unwrap()
     }
 
     fn in_progress(table: TableRef) -> TableSnapshotDoc {
@@ -661,7 +662,7 @@ mod tests {
         ));
     }
 
-    fn job(id: &str, at: u32) -> SnapshotJobDoc {
+    fn job(id: &str, at: i8) -> SnapshotJobDoc {
         SnapshotJobDoc::new(
             id.into(),
             vec![TableRef::new("public", "orders")],
@@ -967,7 +968,7 @@ mod tests {
         assert_eq!(ids, ["a", "c"]);
     }
 
-    fn ended(id: &str, at: u32, finished: u32) -> SnapshotJobDoc {
+    fn ended(id: &str, at: i8, finished: i8) -> SnapshotJobDoc {
         let mut j = job(id, at);
         j.status = JobStatus::Completed;
         j.finished_at = Some(t(finished));
diff --git a/crates/data-avalanche-state/src/tables.rs b/crates/data-avalanche-state/src/tables.rs
index 037d7d2..981cb27 100644
--- a/crates/data-avalanche-state/src/tables.rs
+++ b/crates/data-avalanche-state/src/tables.rs
@@ -10,9 +10,9 @@
 //! after it are dropped, so resuming it from a later checkpoint would skip them. A recorded halt
 //! keeps the table halted at every start until a re-snapshot clears it.
 
-use chrono::{DateTime, Utc};
 use data_avalanche_core::{HaltReason, SourcePosition, TableRef, TableSchema};
 use data_avalanche_storage::escape_segment;
+use jiff::Timestamp;
 use serde::{Deserialize, Serialize};
 
 use crate::doc::{Document, StateError, Versioned};
@@ -61,7 +61,7 @@ pub struct TableHalt {
 #[serde(deny_unknown_fields)]
 pub struct HaltSince {
     pub table: TableRef,
-    pub at: DateTime<Utc>,
+    pub at: Timestamp,
 }
 
 /// `halts.json`: the tracked tables that halted, in table order.
@@ -78,7 +78,7 @@ pub struct HaltsDoc {
 impl HaltsDoc {
     /// When the table's halt began, when it was recorded with its time.
     #[must_use]
-    pub fn since(&self, table: &TableRef) -> Option<DateTime<Utc>> {
+    pub fn since(&self, table: &TableRef) -> Option<Timestamp> {
         self.since.iter().find(|s| &s.table == table).map(|s| s.at)
     }
 }
@@ -164,7 +164,7 @@ impl PipelineDocs {
     /// # Errors
     /// A storage or decode failure.
     pub async fn record_halt(&self, halt: &TableHalt) -> Result<Versioned<HaltsDoc>, StateError> {
-        let now = Utc::now();
+        let now = Timestamp::now();
         self.docs
             .modify(HALTS_KEY, |cur: Option<HaltsDoc>| {
                 let mut doc = cur.unwrap_or_default();
@@ -395,12 +395,15 @@ mod tests {
     async fn a_halt_records_when_it_began() {
         let p = pipeline();
         let orders = TableRef::new("public", "orders");
-        let before = chrono::Utc::now();
+        let before = jiff::Timestamp::now();
         p.record_halt(&halt("orders", HaltReason::TableDropped))
             .await
             .unwrap();
         let first = p.halts().await.unwrap().since(&orders).unwrap();
-        assert!(first >= before && first <= chrono::Utc::now(), "{first}");
+        assert!(
+            first >= before && first <= jiff::Timestamp::now(),
+            "{first}"
+        );
         p.record_halt(&halt("orders", HaltReason::TableDropped))
             .await
             .unwrap();
@@ -440,7 +443,7 @@ mod tests {
         let other = HaltReason::UnsafeDdl {
             detail: "narrowed".into(),
         };
-        let before = chrono::Utc::now();
+        let before = jiff::Timestamp::now();
         p.record_halt(&halt("orders", other)).await.unwrap();
         let since = p.halts().await.unwrap().since(&orders);
         assert!(since.is_some_and(|s| s >= before), "{since:?}");
@@ -458,7 +461,7 @@ mod tests {
 
     #[test]
     fn halts_json_shape() {
-        let at: chrono::DateTime<chrono::Utc> = "2026-11-18T09:30:00Z".parse().unwrap();
+        let at: jiff::Timestamp = "2026-11-18T09:30:00Z".parse().unwrap();
         let doc = HaltsDoc {
             tables: vec![halt(
                 "orders",
diff --git a/crates/data-avalanche-state/tests/lease_conformance.rs b/crates/data-avalanche-state/tests/lease_conformance.rs
index 16f60f3..e8c8c35 100644
--- a/crates/data-avalanche-state/tests/lease_conformance.rs
+++ b/crates/data-avalanche-state/tests/lease_conformance.rs
@@ -6,7 +6,6 @@
 use std::sync::Arc;
 use std::time::Duration;
 
-use chrono::{DateTime, Utc};
 use data_avalanche_state::{Acquired, DocStore, Holder, LeaseDoc, Leases, StateError, Versioned};
 use data_avalanche_storage::{
     Backend, BucketSpec, ObjectStoreVersioned, Timeouts, VersionedStore, open_bucket,
@@ -14,6 +13,7 @@ use data_avalanche_storage::{
 use data_avalanche_testkit::{
     delete_prefix, require_cloud, require_gcs, require_it, required_env, stores, unique_prefix,
 };
+use jiff::Timestamp;
 use object_store::ObjectStore;
 use object_store::memory::InMemory;
 
@@ -35,8 +35,8 @@ fn node(id: impl Into<String>) -> Holder {
     }
 }
 
-fn now() -> DateTime<Utc> {
-    Utc::now()
+fn now() -> Timestamp {
+    Timestamp::now()
 }
 
 async fn mine(l: &Leases, id: &str, who: &str) -> Versioned<LeaseDoc> {
diff --git a/crates/data-avalanche-state/tests/removals.rs b/crates/data-avalanche-state/tests/removals.rs
index b3469eb..d3ba422 100644
--- a/crates/data-avalanche-state/tests/removals.rs
+++ b/crates/data-avalanche-state/tests/removals.rs
@@ -4,10 +4,10 @@
 
 use std::sync::Arc;
 
-use chrono::Utc;
 use data_avalanche_state::{DocStore, RemovalDoc, Removals};
 use data_avalanche_storage::ObjectStoreVersioned;
 use data_avalanche_testkit::{delete_prefix, require_gcs, require_it, stores, unique_prefix};
+use jiff::Timestamp;
 use object_store::ObjectStore;
 
 fn removed(generation: u64) -> RemovalDoc {
@@ -15,7 +15,7 @@ fn removed(generation: u64) -> RemovalDoc {
         pipeline_id: "p".into(),
         generation,
         hash: format!("blake3:{generation}"),
-        removed_at: Utc::now(),
+        removed_at: Timestamp::now(),
         done_at: None,
         records: 0,
     }
@@ -30,7 +30,7 @@ async fn a_record_since_the_read_wins(store: Arc<dyn ObjectStore>, test: &str) {
     let read = removals.pending_versioned("p").await.unwrap().unwrap();
     // Another node adopts a generation that removes `p` again: the removal under way is kept.
     removals.record(&removed(4)).await.unwrap();
-    let done = removals.done_if(&read, Utc::now()).await.unwrap();
+    let done = removals.done_if(&read, Timestamp::now()).await.unwrap();
     assert!(
         !done,
         "a done against the version read before the record is refused"
@@ -42,7 +42,7 @@ async fn a_record_since_the_read_wins(store: Arc<dyn ObjectStore>, test: &str) {
         .expect("still under way");
     assert_eq!((kept.generation, kept.records), (3, 2));
     let read = removals.pending_versioned("p").await.unwrap().unwrap();
-    assert!(removals.done_if(&read, Utc::now()).await.unwrap());
+    assert!(removals.done_if(&read, Timestamp::now()).await.unwrap());
     assert_eq!(removals.pending("p").await.unwrap(), None);
     delete_prefix(store.as_ref(), &prefix).await;
 }
diff --git a/crates/data-avalanche-state/tests/startup.rs b/crates/data-avalanche-state/tests/startup.rs
index 6425e94..8e2debc 100644
--- a/crates/data-avalanche-state/tests/startup.rs
+++ b/crates/data-avalanche-state/tests/startup.rs
@@ -8,7 +8,6 @@ use std::collections::{BTreeMap, HashMap};
 use std::sync::{Arc, Mutex};
 use std::time::Duration;
 
-use chrono::Utc;
 use data_avalanche_config::{
     ClusterAnchor, FingerprintKey, LockBackend, Pipeline, ResolvedConfig, StateLocation,
     check_cluster_anchor, load_str,
@@ -20,6 +19,7 @@ use data_avalanche_state::{
 use data_avalanche_storage::{
     Location, ObjectStoreVersioned, colocated_state, explicit_state, globals_state,
 };
+use jiff::Timestamp;
 use object_store::memory::InMemory;
 
 const CONFIG: &str = r#"
@@ -120,7 +120,7 @@ async fn start(buckets: &Buckets, node: &str, text: &str) -> Result<Started, Str
         hash_algo: HashAlgo::Xxh3,
         fingerprint_key: *FingerprintKey::random().as_bytes(),
         established_by: node.to_owned(),
-        established_at: Utc::now(),
+        established_at: Timestamp::now(),
     };
     let anchor = establish_anchor(&globals, &proposal)
         .await
@@ -149,7 +149,7 @@ async fn start(buckets: &Buckets, node: &str, text: &str) -> Result<Started, Str
     //    (Clustering §9.3): the generation's text, not this node's local file, is the running
     //    config from here on.
     let (generation, _created) = ConfigGenerations::new(globals)
-        .bootstrap_or_adopt(text, node, Utc::now())
+        .bootstrap_or_adopt(text, node, Timestamp::now())
         .await
         .map_err(|e| e.to_string())?;
 
```

The pipeline crate: the worker's times:

```diff
diff --git a/crates/data-avalanche-pipeline/Cargo.toml b/crates/data-avalanche-pipeline/Cargo.toml
index dba7f62..22b9082 100644
--- a/crates/data-avalanche-pipeline/Cargo.toml
+++ b/crates/data-avalanche-pipeline/Cargo.toml
@@ -13,7 +13,7 @@ workspace = true
 arrow-array.workspace = true
 arrow-buffer.workspace = true
 arrow-schema.workspace = true
-chrono.workspace = true
+jiff.workspace = true
 data-avalanche-config.workspace = true
 data-avalanche-core.workspace = true
 data-avalanche-state.workspace = true
diff --git a/crates/data-avalanche-pipeline/src/jobs.rs b/crates/data-avalanche-pipeline/src/jobs.rs
index 0b14638..12e68b9 100644
--- a/crates/data-avalanche-pipeline/src/jobs.rs
+++ b/crates/data-avalanche-pipeline/src/jobs.rs
@@ -6,9 +6,9 @@
 
 use std::collections::{BTreeMap, BTreeSet};
 
-use chrono::{DateTime, Utc};
 use data_avalanche_core::TableRef;
 use data_avalanche_state::{JobTable, JobTableStatus, PipelineDocs, SnapshotJobDoc, StateError};
+use jiff::Timestamp;
 
 /// The unfinished jobs, as a start read them.
 #[derive(Debug, Default)]
@@ -170,7 +170,7 @@ impl Jobs {
         &self,
         docs: &PipelineDocs,
         tables: &BTreeSet<TableRef>,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<(), StateError> {
         let unnoted = |job: &SnapshotJobDoc| {
             job.truncate
@@ -211,7 +211,7 @@ impl Jobs {
         &self,
         docs: &PipelineDocs,
         taken: &Taken,
-        now: DateTime<Utc>,
+        now: Timestamp,
     ) -> Result<(), StateError> {
         let decided = |cancelled: bool, t: &JobTable| match t.status {
             _ if cancelled => !t.status.is_ended(),
@@ -272,7 +272,6 @@ mod tests {
     use std::collections::BTreeMap;
     use std::sync::Arc;
 
-    use chrono::Utc;
     use data_avalanche_config::Pipeline;
     use data_avalanche_core::{
         ColumnSchema, ColumnValue, ColumnValueType as V, HaltReason, Row, SourceError, TableSchema,
@@ -282,6 +281,7 @@ mod tests {
         SnapshotStatus, TableHalt, TableSnapshotDoc,
     };
     use data_avalanche_testkit::{FakeTxn, Method, SinkOp};
+    use jiff::Timestamp;
     use tokio::sync::watch;
 
     use super::Jobs;
@@ -307,7 +307,7 @@ mod tests {
             id.into(),
             tables.iter().map(|n| t(n)).collect(),
             "ops".into(),
-            Utc::now(),
+            Timestamp::now(),
         );
         w.docs.create_snapshot_job(&doc).await.unwrap();
     }
@@ -317,7 +317,7 @@ mod tests {
             id.into(),
             tables.iter().map(|n| t(n)).collect(),
             "ops".into(),
-            Utc::now(),
+            Timestamp::now(),
         )
         .truncating();
         w.docs.create_snapshot_job(&doc).await.unwrap();
@@ -908,7 +908,7 @@ mod tests {
         w.docs
             .update_snapshot_job("p~1", |j| {
                 j.tables[0].status = JobTableStatus::Running;
-                j.settle(Utc::now());
+                j.settle(Timestamp::now());
             })
             .await
             .unwrap();
@@ -1013,7 +1013,7 @@ mod tests {
         w.docs
             .update_snapshot_job("p~1", |j| {
                 j.tables[0].status = JobTableStatus::Running;
-                j.settle(Utc::now());
+                j.settle(Timestamp::now());
             })
             .await
             .unwrap();
@@ -1062,7 +1062,7 @@ mod tests {
         w.docs
             .update_snapshot_job("p~2", |j| {
                 j.tables[0].status = JobTableStatus::Running;
-                j.settle(Utc::now());
+                j.settle(Timestamp::now());
             })
             .await
             .unwrap();
@@ -1214,7 +1214,7 @@ mod tests {
         w.docs
             .update_snapshot_job("p~1", |j| {
                 j.tables[0].status = JobTableStatus::Running;
-                j.settle(Utc::now());
+                j.settle(Timestamp::now());
             })
             .await
             .unwrap();
@@ -1256,7 +1256,7 @@ mod tests {
                 let jt = j.tables.iter_mut().find(|jt| jt.table == t(table)).unwrap();
                 jt.status = JobTableStatus::Running;
                 jt.from_halt = from_halt.map(Into::into);
-                j.settle(Utc::now());
+                j.settle(Timestamp::now());
             })
             .await
             .unwrap();
@@ -1288,7 +1288,7 @@ mod tests {
                 j.cancel = Some(JobCancel {
                     by: "ops".into(),
                     role: "operator".into(),
-                    at: Utc::now(),
+                    at: Timestamp::now(),
                     note: None,
                 });
             })
@@ -1401,7 +1401,7 @@ mod tests {
                 start_position: None,
                 cursor: None,
                 row_count: Some(4),
-                completed_at: Some(Utc::now()),
+                completed_at: Some(Timestamp::now()),
             })
             .await
             .unwrap();
@@ -1458,7 +1458,7 @@ mod tests {
         w.source
             .set_row_estimates(std::collections::BTreeMap::from([(t("a"), 1234)]));
         ask(&w, "p~1", &["a", "b"]).await;
-        let before = Utc::now();
+        let before = Timestamp::now();
         let (mut core, _control, _status) = w.core(&never(2), &[]);
         crate::worker::start(&mut core, None).await.unwrap();
         let j = job(&w, "p~1").await;
@@ -1715,7 +1715,7 @@ mod tests {
         w.docs
             .update_snapshot_job(id, |j| {
                 let jt = j.tables.iter_mut().find(|jt| jt.table == t(table)).unwrap();
-                jt.started_at = Some(Utc::now());
+                jt.started_at = Some(Timestamp::now());
             })
             .await
             .unwrap();
@@ -1755,7 +1755,7 @@ mod tests {
         Jobs::load(&w.docs)
             .await
             .unwrap()
-            .note_truncating(&w.docs, &tables, Utc::now())
+            .note_truncating(&w.docs, &tables, Timestamp::now())
             .await
             .unwrap();
         let noted = w.docs.snapshot_job("p~1").await.unwrap().unwrap();
@@ -1768,7 +1768,7 @@ mod tests {
         Jobs::load(&w.docs)
             .await
             .unwrap()
-            .note_truncating(&w.docs, &tables, Utc::now())
+            .note_truncating(&w.docs, &tables, Timestamp::now())
             .await
             .unwrap();
         let again = w.docs.snapshot_job("p~1").await.unwrap().unwrap();
diff --git a/crates/data-avalanche-pipeline/src/session.rs b/crates/data-avalanche-pipeline/src/session.rs
index 6d141b2..7ec6c71 100644
--- a/crates/data-avalanche-pipeline/src/session.rs
+++ b/crates/data-avalanche-pipeline/src/session.rs
@@ -1169,7 +1169,7 @@ impl<'c> Session<'c> {
         match read {
             Ok(Ok(detail)) => self.core.update(|st| {
                 st.source = detail;
-                st.source_read_at = Some(chrono::Utc::now());
+                st.source_read_at = Some(jiff::Timestamp::now());
             }),
             Ok(Err(e)) => tracing::debug!(error = %e, "the source's detail can't be read"),
             Err(e) => tracing::debug!(error = %e, "the source's detail read ended"),
@@ -1207,7 +1207,7 @@ impl<'c> Session<'c> {
         };
         let rows_read = self.core.rows_read;
         let bytes = self.acc.buffered_bytes() as u64;
-        let now = chrono::Utc::now();
+        let now = jiff::Timestamp::now();
         self.core.status.send_if_modified(|st| {
             let before = (st.caught_up_at, st.left_pending.is_some());
             let changed = read.is_some()
@@ -1595,7 +1595,7 @@ mod tests {
     async fn each_table_s_commits_show_in_its_figures() {
         let w = World::new(&["a", "b"]);
         w.started(&["a", "b"]).await;
-        let before = chrono::Utc::now();
+        let before = jiff::Timestamp::now();
         let (end, st) = session(&w, &flush_each(), &["a", "b"], async |status| {
             w.source.commit(
                 FakeTxn::new()
@@ -1609,7 +1609,7 @@ mod tests {
         end.unwrap();
         let a = &st.tables[&t("a")];
         assert_eq!((a.changes, a.version), (2, w.sink.version(&t("a"))));
-        assert_eq!(a.changes_per_minute(chrono::Utc::now()), 2);
+        assert_eq!(a.changes_per_minute(jiff::Timestamp::now()), 2);
         assert!(a.last_commit.is_some_and(|at| at >= before), "{a:?}");
         assert_eq!(a.cost, Some(data_avalanche_core::CommitCost::default()));
         assert_eq!(st.tables[&t("b")].changes, 1);
diff --git a/crates/data-avalanche-pipeline/src/session/snapshot.rs b/crates/data-avalanche-pipeline/src/session/snapshot.rs
index 2852907..41fc667 100644
--- a/crates/data-avalanche-pipeline/src/session/snapshot.rs
+++ b/crates/data-avalanche-pipeline/src/session/snapshot.rs
@@ -17,13 +17,13 @@ use std::collections::{BTreeMap, BTreeSet, VecDeque};
 use std::sync::Arc;
 use std::time::{Instant, SystemTime, UNIX_EPOCH};
 
-use chrono::{DateTime, Utc};
 use data_avalanche_core::position::Lsn;
 use data_avalanche_core::{
     CdcEvent, Chunk, HaltReason, KeysetCursor, Op, SourceConnector, SourceError, SourcePosition,
     SourceSeq, TableRef, TableSchema, TransactionBoundary,
 };
 use data_avalanche_state::{SnapshotStatus, TableSnapshotDoc};
+use jiff::Timestamp;
 use tokio::task::JoinSet;
 use tracing::Instrument;
 use tracing::field::Empty;
@@ -577,7 +577,7 @@ impl Session<'_> {
                 snap.doc.status = SnapshotStatus::Completed;
                 snap.doc.cursor = None;
                 snap.doc.row_count = Some(rows_done);
-                snap.doc.completed_at = Some(DateTime::<Utc>::from(SystemTime::now()));
+                snap.doc.completed_at = Some(Timestamp::now());
             }
         }
         self.snaps.docs.insert(table.clone(), snap.doc.clone());
diff --git a/crates/data-avalanche-pipeline/src/status.rs b/crates/data-avalanche-pipeline/src/status.rs
index 6da21b0..b6fc90a 100644
--- a/crates/data-avalanche-pipeline/src/status.rs
+++ b/crates/data-avalanche-pipeline/src/status.rs
@@ -4,9 +4,9 @@
 use std::collections::{BTreeMap, BTreeSet, VecDeque};
 use std::time::Duration;
 
-use chrono::{DateTime, Utc};
 use data_avalanche_config::Pipeline;
 use data_avalanche_core::{CommitCost, HaltReason, Op, SourceDetail, SourcePosition, TableRef};
+use jiff::{SignedDuration, Timestamp};
 use tokio::sync::watch;
 
 use crate::Backoff;
@@ -148,7 +148,7 @@ pub struct WorkerStatus {
     /// (streaming or draining), as of the last stream boundary, durable flush or heartbeat; a
     /// reconnect, a pause or the worker's end keeps it. What readers see when the stream isn't
     /// read (S-M13d.3).
-    pub caught_up_at: Option<DateTime<Utc>>,
+    pub caught_up_at: Option<Timestamp>,
     pub rows_read: RowsRead,
     /// Bytes the accumulator buffers and hasn't handed to the writer yet, the open transaction's
     /// included (`data_avalanche_transaction_buffer_bytes`). As of the last stream boundary or
@@ -168,7 +168,7 @@ pub struct WorkerStatus {
     /// What the source keeps for the pipeline, as of `source_read_at`: read every heartbeat. A
     /// failed read keeps the last one.
     pub source: Option<SourceDetail>,
-    pub source_read_at: Option<DateTime<Utc>>,
+    pub source_read_at: Option<Timestamp>,
 }
 
 /// What a stream session left pending when a reconnect ended it (DA-OBS-8).
@@ -191,7 +191,7 @@ pub struct TableCommit {
     pub snapshot: bool,
     pub version: u64,
     pub cost: CommitCost,
-    pub at: DateTime<Utc>,
+    pub at: Timestamp,
     /// How long it took, its retries included.
     pub took: Duration,
 }
@@ -207,7 +207,7 @@ pub struct TableFigures {
     pub changes: u64,
     /// The commits of the last [`CHANGES_WINDOW`].
     recent: VecDeque<Recent>,
-    pub last_commit: Option<DateTime<Utc>>,
+    pub last_commit: Option<Timestamp>,
     /// The table's version after the last commit.
     pub version: Option<u64>,
     /// The cost of the stream's last commit that wrote rows (a snapshot's don't count): a MERGE's
@@ -218,7 +218,7 @@ pub struct TableFigures {
 /// One commit of a table's last [`CHANGES_WINDOW`].
 #[derive(Debug, Clone, Copy, PartialEq, Eq)]
 struct Recent {
-    at: DateTime<Utc>,
+    at: Timestamp,
     /// The stream's changes it wrote; none for a snapshot chunk.
     changes: u64,
     took: Duration,
@@ -244,7 +244,7 @@ impl TableFigures {
             took: c.took,
             rewritten: stream.then_some(c.cost.files_rewritten),
         });
-        let window = chrono::Duration::from_std(CHANGES_WINDOW).expect("a minute");
+        let window = SignedDuration::try_from(CHANGES_WINDOW).expect("a minute");
         while self.recent.front().is_some_and(|r| r.at <= c.at - window) {
             self.recent.pop_front();
         }
@@ -252,25 +252,25 @@ impl TableFigures {
 
     /// The changes committed in the [`CHANGES_WINDOW`] before `now`.
     #[must_use]
-    pub fn changes_per_minute(&self, now: DateTime<Utc>) -> u64 {
+    pub fn changes_per_minute(&self, now: Timestamp) -> u64 {
         self.window(now).map(|r| r.changes).sum()
     }
 
     /// The longest commit of the [`CHANGES_WINDOW`] before `now`; `None` without one.
     #[must_use]
-    pub fn slowest_commit(&self, now: DateTime<Utc>) -> Option<Duration> {
+    pub fn slowest_commit(&self, now: Timestamp) -> Option<Duration> {
         self.window(now).map(|r| r.took).max()
     }
 
     /// The most files a stream commit of the [`CHANGES_WINDOW`] before `now` rewrote; `None`
     /// when none wrote rows.
     #[must_use]
-    pub fn most_rewritten(&self, now: DateTime<Utc>) -> Option<u64> {
+    pub fn most_rewritten(&self, now: Timestamp) -> Option<u64> {
         self.window(now).filter_map(|r| r.rewritten).max()
     }
 
-    fn window(&self, now: DateTime<Utc>) -> impl Iterator<Item = &Recent> {
-        let window = chrono::Duration::from_std(CHANGES_WINDOW).expect("a minute");
+    fn window(&self, now: Timestamp) -> impl Iterator<Item = &Recent> {
+        let window = SignedDuration::try_from(CHANGES_WINDOW).expect("a minute");
         self.recent.iter().filter(move |r| r.at > now - window)
     }
 }
@@ -322,7 +322,7 @@ impl WorkerStatus {
     /// The stream's frontier and pending start were updated at `at`: what an earlier session
     /// left goes once this one has read as far, and a running stream with nothing pending is
     /// caught up as of `at`. Positions that don't compare say the earlier changes are gone.
-    pub(crate) fn progressed(&mut self, at: DateTime<Utc>) {
+    pub(crate) fn progressed(&mut self, at: Timestamp) {
         let past = self
             .left_pending
             .as_ref()
@@ -450,7 +450,7 @@ mod tests {
                 rows_copied: 0,
                 files: Some(10),
             },
-            at: DateTime::from_timestamp(secs, 0).unwrap(),
+            at: Timestamp::from_second(secs).unwrap(),
             took: Duration::from_millis(rows * 10),
         }
     }
@@ -466,7 +466,7 @@ mod tests {
         let f = &st.tables[&TableRef::new("public", "t")];
         assert_eq!(f.changes, 8, "a snapshot's rows aren't changes");
         assert_eq!(f.version, Some(1_055));
-        assert_eq!(f.last_commit, DateTime::from_timestamp(1_055, 0));
+        assert_eq!(f.last_commit, Timestamp::from_second(1_055).ok());
         assert_eq!(
             f.cost,
             Some(CommitCost {
@@ -475,7 +475,7 @@ mod tests {
                 files: Some(10)
             })
         );
-        let at = |secs| DateTime::from_timestamp(secs, 0).unwrap();
+        let at = |secs| Timestamp::from_second(secs).unwrap();
         assert_eq!(f.changes_per_minute(at(1_055)), 8);
         assert_eq!(
             f.changes_per_minute(at(1_060)),
@@ -494,7 +494,7 @@ mod tests {
         st.committed(&commit(500, true, 1_030));
         st.committed(&commit(3, false, 1_050));
         let f = &st.tables[&TableRef::new("public", "t")];
-        let at = |secs| DateTime::from_timestamp(secs, 0).unwrap();
+        let at = |secs| Timestamp::from_second(secs).unwrap();
         assert_eq!(f.slowest_commit(at(1_055)), Some(Duration::from_secs(5)));
         assert_eq!(f.most_rewritten(at(1_055)), Some(7));
         assert_eq!(
@@ -518,7 +518,7 @@ mod tests {
         let f = &st.tables[&TableRef::new("public", "t")];
         assert_eq!(
             (f.version, f.last_commit),
-            (Some(1_010), DateTime::from_timestamp(1_010, 0))
+            (Some(1_010), Timestamp::from_second(1_010).ok())
         );
         assert_eq!(
             f.cost,
@@ -535,7 +535,7 @@ mod tests {
     #[test]
     fn a_reconnect_keeps_what_readers_lack_until_read_again() {
         use data_avalanche_core::position::Lsn;
-        let at = |secs| DateTime::from_timestamp(secs, 0).unwrap();
+        let at = |secs| Timestamp::from_second(secs).unwrap();
         let mut st = WorkerStatus {
             phase: Phase::Streaming,
             ..WorkerStatus::default()
diff --git a/crates/data-avalanche-pipeline/src/worker.rs b/crates/data-avalanche-pipeline/src/worker.rs
index 8474187..ee86c9a 100644
--- a/crates/data-avalanche-pipeline/src/worker.rs
+++ b/crates/data-avalanche-pipeline/src/worker.rs
@@ -9,7 +9,6 @@ use std::sync::Arc;
 use std::sync::atomic::{AtomicBool, Ordering};
 use std::time::Instant;
 
-use chrono::Utc;
 use data_avalanche_config::{Pipeline, SnapshotMode};
 use data_avalanche_core::{
     Checkpoint, ColumnSchema, CommitMarker, CommitOutcome, HaltReason, PositionRange, SchemaHint,
@@ -18,6 +17,7 @@ use data_avalanche_core::{
 };
 use data_avalanche_state::{PipelineDocs, SnapshotStatus, StateError, TableHalt, TableSnapshotDoc};
 use data_avalanche_storage::StoreError;
+use jiff::Timestamp;
 use tokio::sync::{mpsc, watch};
 
 use crate::decide::{Decision, Facts, Plan, decide};
@@ -1180,7 +1180,7 @@ pub(crate) async fn start(core: &mut Core, lost: Option<Checkpoint>) -> Result<(
     }
     core.may_write()?;
     let noting: BTreeSet<TableRef> = to_empty.iter().map(|s| s.table().clone()).collect();
-    jobs.note_truncating(&core.docs, &noting, Utc::now())
+    jobs.note_truncating(&core.docs, &noting, Timestamp::now())
         .await?;
     for schema in to_empty {
         // Under the key the sink table records (`commit_empty`), which is the session's here; for
@@ -1216,7 +1216,7 @@ pub(crate) async fn start(core: &mut Core, lost: Option<Checkpoint>) -> Result<(
     taken.started = started;
     taken.failed = failed;
     core.may_write()?;
-    jobs.record(&core.docs, &taken, Utc::now()).await?;
+    jobs.record(&core.docs, &taken, Timestamp::now()).await?;
     // A copy's halt goes once its job carries it: the pipeline doesn't replicate the table, and
     // no job can clear the halt of a table gone. It is the halt of a table neither configured
     // nor cached (a table taken out of the config keeps its schema) nor read now.
@@ -2361,7 +2361,7 @@ mod tests {
         }
         .build();
         let end = run_with(&p, deps(&w), async |h| {
-            let before = Utc::now();
+            let before = Timestamp::now();
             w.source.commit(FakeTxn::new().insert(&t("a"), row(1, "x")));
             wait_until("the change durable, nothing pending", || {
                 let st = h.status.borrow();
diff --git a/crates/data-avalanche-pipeline/src/writer.rs b/crates/data-avalanche-pipeline/src/writer.rs
index 49f0293..3368661 100644
--- a/crates/data-avalanche-pipeline/src/writer.rs
+++ b/crates/data-avalanche-pipeline/src/writer.rs
@@ -257,7 +257,7 @@ impl Writer {
                         snapshot: cs.snapshot,
                         version,
                         cost,
-                        at: chrono::Utc::now(),
+                        at: jiff::Timestamp::now(),
                         took: at.elapsed(),
                     }));
                     observer.committed(&cs.table, rows, cost, at.elapsed());
```

The cluster crate: the controller's, gossip's and history's times:

```diff
diff --git a/crates/data-avalanche-cluster/Cargo.toml b/crates/data-avalanche-cluster/Cargo.toml
index fc4f290..5079425 100644
--- a/crates/data-avalanche-cluster/Cargo.toml
+++ b/crates/data-avalanche-cluster/Cargo.toml
@@ -12,7 +12,7 @@ workspace = true
 [dependencies]
 blake3.workspace = true
 bytes.workspace = true
-chrono.workspace = true
+jiff.workspace = true
 data-avalanche-config.workspace = true
 data-avalanche-core.workspace = true
 data-avalanche-pipeline.workspace = true
diff --git a/crates/data-avalanche-cluster/src/claim.rs b/crates/data-avalanche-cluster/src/claim.rs
index 879369c..0329969 100644
--- a/crates/data-avalanche-cluster/src/claim.rs
+++ b/crates/data-avalanche-cluster/src/claim.rs
@@ -5,9 +5,9 @@
 //! earlier term, taken over at once under the next epoch. A patient claim waits for its own
 //! holder's lease too.
 
-use chrono::Utc;
 use data_avalanche_state::{Acquired, Holder, LeaseDoc, Leases, StateError, Versioned};
 use data_avalanche_storage::ObjectVersion;
+use jiff::Timestamp;
 use tokio::time::Instant;
 
 use crate::LeaseTiming;
@@ -90,7 +90,7 @@ impl Claim {
                 &self.pipeline_id,
                 &self.holder,
                 self.timing.duration,
-                Utc::now(),
+                Timestamp::now(),
             )
             .await?
         {
@@ -139,7 +139,13 @@ impl Claim {
         let sent = Instant::now();
         match self
             .leases
-            .take_over_at(&seen, &self.holder, self.timing.duration, Utc::now(), floor)
+            .take_over_at(
+                &seen,
+                &self.holder,
+                self.timing.duration,
+                Timestamp::now(),
+                floor,
+            )
             .await
         {
             Ok(lease) => {
@@ -201,7 +207,7 @@ pub async fn release(leases: &Leases, lease: &Versioned<LeaseDoc>) -> Result<(),
     let mut attempt = 0;
     loop {
         attempt += 1;
-        let Err(e) = leases.release(&from, Utc::now()).await else {
+        let Err(e) = leases.release(&from, Timestamp::now()).await else {
             return Ok(());
         };
         match leases.observe(&lease.doc.pipeline_id).await? {
@@ -533,9 +539,14 @@ mod tests {
         let ls = leases(&store);
         let lease = acquired(&ls, "a").await;
         let seen = ls.observe("p").await.unwrap().unwrap();
-        ls.take_over(&seen, &holder("b"), timing().duration, chrono::Utc::now())
-            .await
-            .unwrap();
+        ls.take_over(
+            &seen,
+            &holder("b"),
+            timing().duration,
+            jiff::Timestamp::now(),
+        )
+        .await
+        .unwrap();
         release(&ls, &lease).await.unwrap();
         let stored = ls.observe("p").await.unwrap().unwrap();
         assert!(stored.doc.is_held_by(&holder("b")), "{stored:?}");
diff --git a/crates/data-avalanche-cluster/src/cluster_tests.rs b/crates/data-avalanche-cluster/src/cluster_tests.rs
index 0dbf03f..a2f8ed5 100644
--- a/crates/data-avalanche-cluster/src/cluster_tests.rs
+++ b/crates/data-avalanche-cluster/src/cluster_tests.rs
@@ -272,7 +272,7 @@ async fn undone_removal(c: &TestCluster, id: &str) {
             pipeline_id: id.into(),
             generation: 1,
             hash: first.doc.hash,
-            removed_at: chrono::Utc::now(),
+            removed_at: jiff::Timestamp::now(),
             done_at: None,
             records: 0,
         })
diff --git a/crates/data-avalanche-cluster/src/controller.rs b/crates/data-avalanche-cluster/src/controller.rs
index 38c9667..3bac3e4 100644
--- a/crates/data-avalanche-cluster/src/controller.rs
+++ b/crates/data-avalanche-cluster/src/controller.rs
@@ -12,7 +12,6 @@ use std::sync::Arc;
 use std::sync::atomic::AtomicBool;
 use std::time::{Duration, SystemTime, UNIX_EPOCH};
 
-use chrono::{DateTime, Utc};
 use data_avalanche_config::{Attention, Pipeline};
 use data_avalanche_core::{
     CommitCost, SchemaChange, Sink, SourceConnector, SourceDetail, SourceError, SourcePosition,
@@ -30,6 +29,7 @@ use data_avalanche_telemetry::{
     JobOutcome, Metrics, PipelineLabels, PipelineMetrics, PipelineStatus, RowsRead, SnapshotState,
     Totals, Written,
 };
+use jiff::Timestamp;
 use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
 use tokio::task::JoinHandle;
 use tokio::time::{Instant, MissedTickBehavior};
@@ -136,7 +136,7 @@ pub struct ControllerStatus {
     /// latest `caught_up_at` a worker reported while nothing of the term was pending. Kept while
     /// no worker runs and across the term's workers; a new term (a failover, or this node's
     /// restart) starts without one (S-M13d.3).
-    pub caught_up_at: Option<DateTime<Utc>>,
+    pub caught_up_at: Option<Timestamp>,
 }
 
 impl ControllerStatus {
@@ -146,11 +146,11 @@ impl ControllerStatus {
     /// all of them when none waits. Otherwise (a source outage, a retry, an error, a pause, a
     /// stop) as of when the term was last caught up; `None` when that isn't known either, or no
     /// worker runs. The pipeline's live figures and its history's `lag_seconds` read it.
-    pub fn fresh_as_of(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
+    pub fn fresh_as_of(&self, now: Timestamp) -> Option<Timestamp> {
         let w = self.worker.as_ref()?;
         let pending = self
             .pending_since_micros
-            .and_then(DateTime::from_timestamp_micros)
+            .and_then(|us| Timestamp::from_microsecond(us).ok())
             .map(|at| at.min(now));
         let streams = matches!(self.actual, Some(Actual::Running)) && w.phase == Phase::Streaming;
         if streams {
@@ -410,7 +410,7 @@ fn status_doc(node_id: &str, s: &ControllerStatus) -> Option<StatusDoc> {
         error,
         code,
         degraded: s.worker.as_ref().and_then(|w| w.degraded.clone()),
-        written_at: chrono::Utc::now(),
+        written_at: jiff::Timestamp::now(),
     })
 }
 
@@ -525,7 +525,7 @@ struct Lag {
     kept: Option<Pending>,
     own: Option<Pending>,
     /// The term's last caught-up time ([`ControllerStatus::caught_up_at`]).
-    caught_up_at: Option<DateTime<Utc>>,
+    caught_up_at: Option<Timestamp>,
 }
 
 impl Lag {
@@ -1498,7 +1498,7 @@ impl PipelineController {
     async fn removal_done(&self) {
         if let Err(e) = self
             .removals
-            .done(&self.pipeline.id, chrono::Utc::now())
+            .done(&self.pipeline.id, jiff::Timestamp::now())
             .await
         {
             tracing::warn!(
@@ -1596,7 +1596,7 @@ impl PipelineController {
             .as_ref()
             .is_some_and(|p| undoes(&self.pipeline, p))
         {
-            match self.removals.done_if(&read, chrono::Utc::now()).await {
+            match self.removals.done_if(&read, jiff::Timestamp::now()).await {
                 Ok(true) => tracing::info!(
                     pipeline = %self.pipeline.name,
                     generation = current.generation,
@@ -2195,7 +2195,7 @@ mod tests {
     #[test]
     fn the_term_s_caught_up_time_waits_for_the_next_worker_to_read_as_far() {
         let at = |lsn| Some(SourcePosition::Pg(data_avalanche_core::position::Lsn(lsn)));
-        let time = |secs| chrono::DateTime::from_timestamp(secs, 0);
+        let time = |secs| Timestamp::from_second(secs).ok();
         let status = |read, unsynced, caught_up_at| WorkerStatus {
             read,
             checkpoint: at(40),
@@ -2537,7 +2537,7 @@ mod tests {
     fn asked(id: &str) -> data_avalanche_state::Request {
         data_avalanche_state::Request {
             id: id.into(),
-            at: chrono::Utc::now(),
+            at: jiff::Timestamp::now(),
         }
     }
 
@@ -2769,7 +2769,7 @@ mod tests {
             "orders~0192f0c47d5e7d5e8f0a1b2c3d4e5f60".into(),
             vec![t("a"), t("b")],
             "ops".into(),
-            chrono::Utc::now(),
+            jiff::Timestamp::now(),
         );
         for status in [JobStatus::Queued, JobStatus::Running] {
             job.status = status;
@@ -2800,7 +2800,7 @@ mod tests {
         job.cancel = Some(JobCancel {
             by: "Oleksii".into(),
             role: "operator".into(),
-            at: chrono::Utc::now(),
+            at: jiff::Timestamp::now(),
             note: None,
         });
         assert_eq!(
@@ -2819,7 +2819,7 @@ mod tests {
             id.into(),
             tables.iter().map(|n| t(n)).collect(),
             "ops".into(),
-            chrono::Utc::now(),
+            jiff::Timestamp::now(),
         );
         docs.create_snapshot_job(&doc).await.unwrap();
     }
@@ -3659,7 +3659,7 @@ mod tests {
         assert!(leases(&store).observe("p").await.unwrap().is_none());
         assert_eq!(f.builds(), 0);
         removals(&store)
-            .done("p", chrono::Utc::now())
+            .done("p", jiff::Timestamp::now())
             .await
             .unwrap();
         let start = Instant::now();
@@ -3728,7 +3728,7 @@ mod tests {
         assert!(leases(&store).observe("p").await.unwrap().is_none());
         assert_eq!(f.builds(), 0);
         removals(&store)
-            .done("old", chrono::Utc::now())
+            .done("old", jiff::Timestamp::now())
             .await
             .unwrap();
         let start = Instant::now();
@@ -3835,7 +3835,7 @@ mod tests {
         assert!(!live.doc.released);
         assert_eq!(f.source.teardowns(), 0, "nothing is torn down under it");
         removals(&store)
-            .done("p", chrono::Utc::now())
+            .done("p", jiff::Timestamp::now())
             .await
             .unwrap();
         tokio::time::timeout(Duration::from_secs(60), orphan)
diff --git a/crates/data-avalanche-cluster/src/coordinator.rs b/crates/data-avalanche-cluster/src/coordinator.rs
index 5a5464a..0c9d22e 100644
--- a/crates/data-avalanche-cluster/src/coordinator.rs
+++ b/crates/data-avalanche-cluster/src/coordinator.rs
@@ -9,7 +9,6 @@ use std::fmt::Debug;
 use std::sync::{Arc, Mutex as StdMutex, PoisonError};
 use std::time::Duration;
 
-use chrono::Utc;
 use data_avalanche_config::{
     ConfigDiff, Env, FingerprintKey, Fingerprints, Globals, MaskError, Mutability, Pipeline,
     PipelineChange, Report, ResolvedConfig, WrittenDiff, diff, diff_with, diff_written,
@@ -21,6 +20,7 @@ use data_avalanche_state::{
     GenerationRecord, PipelineDocs, RemovalDoc, Removals, StateError, Versioned, config_hash,
 };
 use data_avalanche_telemetry::Metrics;
+use jiff::Timestamp;
 use thiserror::Error;
 use tokio::sync::{Mutex, watch};
 use tokio::task::JoinHandle;
@@ -432,7 +432,7 @@ impl ConfigCoordinator {
             }
             match d
                 .generations
-                .publish(&current.pointer, text, &d.node_id, Utc::now())
+                .publish(&current.pointer, text, &d.node_id, Timestamp::now())
                 .await
             {
                 Ok(published) => {
@@ -636,7 +636,7 @@ impl Inner {
                     pipeline_id: id.clone(),
                     generation: running.generation.doc.generation,
                     hash: running.generation.doc.hash.clone(),
-                    removed_at: Utc::now(),
+                    removed_at: Timestamp::now(),
                     done_at: None,
                     records: 0,
                 };
@@ -996,7 +996,7 @@ mod tests {
                 let other = ConfigGenerations::new(DocStore::new(Arc::clone(&self.inner)));
                 let current = other.current().await.unwrap().unwrap();
                 other
-                    .publish(&current.pointer, &text, "n2", Utc::now())
+                    .publish(&current.pointer, &text, "n2", Timestamp::now())
                     .await
                     .unwrap();
             }
@@ -1067,7 +1067,7 @@ mod tests {
         let generations = ConfigGenerations::new(DocStore::new(Arc::clone(&store)));
         let removals = Removals::new(DocStore::new(store));
         let (first, created) = generations
-            .bootstrap_or_adopt(text, "n1", Utc::now())
+            .bootstrap_or_adopt(text, "n1", Timestamp::now())
             .await
             .unwrap();
         assert!(created);
@@ -1151,7 +1151,7 @@ mod tests {
         async fn publish_elsewhere(&self, text: &str) -> u64 {
             let current = self.generations.current().await.unwrap().unwrap();
             self.generations
-                .publish(&current.pointer, text, "n2", Utc::now())
+                .publish(&current.pointer, text, "n2", Timestamp::now())
                 .await
                 .unwrap()
                 .pointer
diff --git a/crates/data-avalanche-cluster/src/events.rs b/crates/data-avalanche-cluster/src/events.rs
index fa2698c..e420f0d 100644
--- a/crates/data-avalanche-cluster/src/events.rs
+++ b/crates/data-avalanche-cluster/src/events.rs
@@ -10,11 +10,11 @@ use std::collections::BTreeMap;
 use std::sync::Arc;
 use std::time::Duration;
 
-use chrono::Utc;
 use data_avalanche_core::{HaltReason, TableRef};
 use data_avalanche_pipeline::Phase;
 use data_avalanche_state::{ActualState, EventDoc, EventSeverity, Events, HaltsDoc, StatusDoc};
 use data_avalanche_telemetry::Metrics;
+use jiff::Timestamp;
 use tokio::sync::{mpsc, watch};
 use tokio::task::JoinHandle;
 
@@ -99,7 +99,7 @@ impl Recorder {
 
     /// An event of this node, now.
     pub fn event(&self, kind: &str, severity: EventSeverity, text: impl Into<String>) -> EventDoc {
-        EventDoc::new(Utc::now(), &self.node, kind, severity, text)
+        EventDoc::new(Timestamp::now(), &self.node, kind, severity, text)
     }
 
     /// An event of pipeline `id` (the console links it), now.
@@ -174,7 +174,7 @@ pub async fn expire_events(events: Arc<Events>, retention: watch::Receiver<Durat
     tokio::time::sleep(Duration::from_secs(60)).await;
     loop {
         let keep = *retention.borrow();
-        match events.prune(keep, Utc::now()).await {
+        match events.prune(keep, Timestamp::now()).await {
             Ok(0) => {}
             Ok(n) => tracing::info!(deleted = n, "expired events deleted"),
             Err(e) => tracing::warn!("expired events undeleted, tried again later: {e}"),
@@ -478,6 +478,8 @@ mod tests {
     use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
     use object_store::memory::InMemory;
 
+    use jiff::SignedDuration;
+
     use super::*;
 
     /// A store whose first `fail` creates fail; with `hang`, every create waits forever.
@@ -648,7 +650,7 @@ mod tests {
             error: error.map(str::to_owned),
             code: None,
             degraded: degraded.map(str::to_owned),
-            written_at: Utc::now(),
+            written_at: Timestamp::now(),
         }
     }
 
@@ -861,7 +863,7 @@ mod tests {
 
     /// Writes an event dated `days` ago straight to the store.
     async fn aged(events: &Events, days: i64, text: &str) {
-        let at = Utc::now() - chrono::Duration::days(days);
+        let at = Timestamp::now() - SignedDuration::from_hours(24 * days);
         let event = EventDoc::new(at, "node-a", "member.joined", EventSeverity::Info, text);
         events.record(&event).await.unwrap();
     }
diff --git a/crates/data-avalanche-cluster/src/gossip.rs b/crates/data-avalanche-cluster/src/gossip.rs
index be513bd..fe7902f 100644
--- a/crates/data-avalanche-cluster/src/gossip.rs
+++ b/crates/data-avalanche-cluster/src/gossip.rs
@@ -15,12 +15,12 @@ use std::sync::Arc;
 use std::time::Duration;
 
 use bytes::Bytes;
-use chrono::{DateTime, Utc};
 use data_avalanche_telemetry::{Metrics, Suspicion};
 use foca::{
     AccumulatingRuntime, Foca, Incarnation, Message, NoCustomBroadcast, OwnedNotification,
     PeriodicParams, PostcardCodec, ProbeNumber, State,
 };
+use jiff::{SignedDuration, Timestamp};
 use rand::rngs::StdRng;
 use serde::{Deserialize, Serialize};
 use tokio::sync::{mpsc, oneshot, watch};
@@ -58,22 +58,22 @@ pub struct NodeMeta {
 #[derive(Debug, Clone, Default, PartialEq, Eq)]
 pub struct GossipFigures {
     /// The member the last probe pinged, and when.
-    pub last_probe: Option<(String, DateTime<Utc>)>,
+    pub last_probe: Option<(String, Timestamp)>,
     /// That probe's round trip, once its ack came.
     pub probe_rtt: Option<Duration>,
     /// The members this node suspected (its probe of them failed), and when, in the last
     /// [`SUSPICIONS_KEPT`]: the last [`SUSPICIONS_LISTED`], the others counted
     /// ([`Self::raised_more`]).
-    pub raised: Vec<(String, DateTime<Utc>)>,
+    pub raised: Vec<(String, Timestamp)>,
     /// When the others suspected this node, in the last [`SUSPICIONS_KEPT`]: it refuted (foca
     /// raises its own incarnation, which its packets carry), or it was declared down and
     /// rejoined. The last [`SUSPICIONS_LISTED`], the others counted
     /// ([`Self::received_more`]).
-    pub received: Vec<DateTime<Utc>>,
+    pub received: Vec<Timestamp>,
     /// The suspicions raised beyond those listed, by the hour they were raised in.
-    raised_unlisted: BTreeMap<DateTime<Utc>, u64>,
+    raised_unlisted: BTreeMap<Timestamp, u64>,
     /// The suspicions received beyond those listed, by the hour.
-    received_unlisted: BTreeMap<DateTime<Utc>, u64>,
+    received_unlisted: BTreeMap<Timestamp, u64>,
 }
 
 /// How long the figures keep a suspicion.
@@ -83,29 +83,29 @@ pub const SUSPICIONS_KEPT: Duration = Duration::from_secs(24 * 3600);
 pub const SUSPICIONS_LISTED: usize = 100;
 
 /// The hour `at` falls in.
-fn hour_of(at: DateTime<Utc>) -> DateTime<Utc> {
-    let s = at.timestamp();
-    DateTime::from_timestamp(s - s.rem_euclid(3600), 0).unwrap_or(at)
+fn hour_of(at: Timestamp) -> Timestamp {
+    let s = at.as_second();
+    Timestamp::from_second(s - s.rem_euclid(3600))
+        .ok()
+        .unwrap_or(at)
 }
 
 impl GossipFigures {
     /// Forgets the suspicions older than [`SUSPICIONS_KEPT`] before `now`; a counted one with
     /// its hour, once all of that hour is.
-    pub fn forget_before(&mut self, now: DateTime<Utc>) {
-        let kept = chrono::Duration::from_std(SUSPICIONS_KEPT).unwrap_or(chrono::Duration::MAX);
-        let since = now
-            .checked_sub_signed(kept)
-            .unwrap_or(DateTime::<Utc>::MIN_UTC);
+    pub fn forget_before(&mut self, now: Timestamp) {
+        let kept = SignedDuration::try_from(SUSPICIONS_KEPT).unwrap_or(SignedDuration::MAX);
+        let since = now.checked_sub(kept).ok().unwrap_or(Timestamp::MIN);
         self.raised.retain(|(_, at)| *at >= since);
         self.received.retain(|at| *at >= since);
         let in_window =
-            |hour: &DateTime<Utc>, _: &mut u64| *hour + chrono::Duration::hours(1) > since;
+            |hour: &Timestamp, _: &mut u64| *hour + SignedDuration::from_hours(1) > since;
         self.raised_unlisted.retain(in_window);
         self.received_unlisted.retain(in_window);
     }
 
     /// A suspicion this node raised of `node` at `at`.
-    pub(crate) fn raise(&mut self, node: String, at: DateTime<Utc>) {
+    pub(crate) fn raise(&mut self, node: String, at: Timestamp) {
         self.raised.push((node, at));
         if self.raised.len() > SUSPICIONS_LISTED {
             let (_, oldest) = self.raised.remove(0);
@@ -115,7 +115,7 @@ impl GossipFigures {
     }
 
     /// A suspicion of this node received at `at`.
-    pub(crate) fn receive(&mut self, at: DateTime<Utc>) {
+    pub(crate) fn receive(&mut self, at: Timestamp) {
         self.received.push(at);
         if self.received.len() > SUSPICIONS_LISTED {
             let oldest = self.received.remove(0);
@@ -603,7 +603,7 @@ impl Actor {
     /// failed probe is a suspicion raised; a packet carrying a higher incarnation of this node
     /// is a suspicion of it refuted, and a rejoin one that ended in its being declared down.
     fn notified(&mut self, n: OwnedNotification<NodeIdentity>) {
-        let now = Utc::now();
+        let now = Timestamp::now();
         match n {
             OwnedNotification::DataSent(h) => {
                 if let Message::Ping(probe) = h.message {
@@ -646,7 +646,7 @@ impl Actor {
     }
 
     /// The others suspected this node.
-    fn suspected(&mut self, now: DateTime<Utc>) {
+    fn suspected(&mut self, now: Timestamp) {
         self.figures.send_modify(|f| f.receive(now));
         if let Some(m) = &self.metrics {
             m.gossip_suspicion(Suspicion::Received);
@@ -967,8 +967,8 @@ mod tests {
 
     #[test]
     fn suspicions_older_than_a_day_are_forgotten() {
-        let now = Utc::now();
-        let old = now - chrono::Duration::hours(25);
+        let now = Timestamp::now();
+        let old = now - SignedDuration::from_hours(25);
         let mut f = GossipFigures {
             raised: vec![("b".into(), old), ("c".into(), now)],
             received: vec![old, now],
@@ -983,11 +983,11 @@ mod tests {
     /// rest, by the hour, until they too are a day old.
     #[test]
     fn the_figures_list_the_last_suspicions_and_count_the_others() {
-        let now = Utc::now();
+        let now = Timestamp::now();
         let mut f = GossipFigures::default();
         let n = SUSPICIONS_LISTED + 50;
         for i in 0..n {
-            let at = now + chrono::Duration::seconds(i as i64);
+            let at = now + SignedDuration::from_secs(i as i64);
             f.raise(format!("m{i}"), at);
             f.receive(at);
         }
@@ -995,7 +995,7 @@ mod tests {
         assert_eq!(f.raised[0].0, "m50", "the newest kept");
         assert_eq!(f.received.len(), SUSPICIONS_LISTED);
         assert_eq!((f.raised_more(), f.received_more()), (50, 50));
-        f.forget_before(now + chrono::Duration::hours(26));
+        f.forget_before(now + SignedDuration::from_hours(26));
         assert_eq!(f, GossipFigures::default(), "a day later, nothing is left");
     }
 
diff --git a/crates/data-avalanche-cluster/src/history.rs b/crates/data-avalanche-cluster/src/history.rs
index 8992a7c..4869439 100644
--- a/crates/data-avalanche-cluster/src/history.rs
+++ b/crates/data-avalanche-cluster/src/history.rs
@@ -11,7 +11,6 @@ use std::collections::{BTreeMap, BTreeSet};
 use std::sync::Arc;
 use std::time::Duration;
 
-use chrono::{DateTime, TimeDelta, Utc};
 use data_avalanche_core::TableRef;
 use data_avalanche_state::{
     CLOSED_AFTER, ChartChunk, ChartScope, Charts, SAMPLE_EVERY, TABLE_SAMPLE_EVERY, chart_key,
@@ -19,6 +18,7 @@ use data_avalanche_state::{
 };
 use data_avalanche_telemetry::{Metrics, ProcessFigures};
 use futures_util::{StreamExt, stream};
+use jiff::{SignedDuration, Timestamp};
 use serde_json::{Map, Value, json};
 use tokio::sync::{oneshot, watch};
 use tokio::time::MissedTickBehavior;
@@ -53,7 +53,7 @@ struct Open {
     /// A series it didn't have at the last write: written at the next call.
     fresh: bool,
     /// The last write; `None` before the first.
-    written_at: Option<DateTime<Utc>>,
+    written_at: Option<Timestamp>,
     /// Its hour or its lease term ended: written once more, then dropped.
     ended: bool,
 }
@@ -67,7 +67,7 @@ pub struct Sampler {
     /// By chunk key.
     open: BTreeMap<String, Open>,
     /// Per pipeline, its snapshots' rows done at the last sample, and its term's writer.
-    copied: BTreeMap<String, (String, DateTime<Utc>, u64)>,
+    copied: BTreeMap<String, (String, Timestamp, u64)>,
     /// Whether a stream is open: the samples are sent as taken only then.
     live: bool,
 }
@@ -97,7 +97,7 @@ impl Sampler {
     /// term ends. Returns each scope's sample as a live message (`samples`, M13f): a chart's tail.
     pub fn sample(
         &mut self,
-        now: DateTime<Utc>,
+        now: Timestamp,
         statuses: &BTreeMap<String, ControllerStatus>,
         process: &ProcessFigures,
         slowest_renewal: Option<Duration>,
@@ -105,7 +105,7 @@ impl Sampler {
     ) -> Vec<Live> {
         let mut sent = Vec::new();
         let hour = hour_of(now);
-        let t = u16::try_from((now - hour).num_seconds()).unwrap_or(u16::MAX);
+        let t = u16::try_from((now - hour).as_secs()).unwrap_or(u16::MAX);
         let mut current = Vec::new();
         for (id, s) in statuses {
             let (Some(epoch), Some(actual)) = (s.owner_epoch, s.actual.as_ref()) else {
@@ -158,12 +158,7 @@ impl Sampler {
 
     /// A scope's sample at `now` as a live message: its series, and its tables' (none when it
     /// has no value).
-    fn sampled(
-        &self,
-        scope: &ChartScope,
-        now: DateTime<Utc>,
-        (own, tables): &Values,
-    ) -> Option<Live> {
+    fn sampled(&self, scope: &ChartScope, now: Timestamp, (own, tables): &Values) -> Option<Live> {
         if own.is_empty() && tables.iter().all(|(_, v)| v.is_empty()) {
             return None;
         }
@@ -188,7 +183,7 @@ impl Sampler {
                 "node": self.node,
                 "scope": kind,
                 "pipeline": pipeline,
-                "at": now.timestamp(),
+                "at": now.as_second(),
                 "series": values(own),
                 "tables": tables,
             }),
@@ -201,7 +196,7 @@ impl Sampler {
         id: &str,
         writer: &str,
         s: &ControllerStatus,
-        now: DateTime<Utc>,
+        now: Timestamp,
         tables: bool,
         known: &BTreeSet<String>,
     ) -> Values {
@@ -210,7 +205,7 @@ impl Sampler {
         };
         let mut own = Vec::new();
         if let Some(fresh) = s.fresh_as_of(now) {
-            own.push(("lag_seconds", (now - fresh).as_seconds_f64().max(0.0)));
+            own.push(("lag_seconds", (now - fresh).as_secs_f64().max(0.0)));
         }
         let changes: u64 = w.tables.values().map(|f| f.changes_per_minute(now)).sum();
         own.push(("changes_per_minute", changes as f64));
@@ -229,7 +224,7 @@ impl Sampler {
                 && rows >= *was
                 && now > *at
             {
-                let secs = (now - *at).as_seconds_f64();
+                let secs = (now - *at).as_secs_f64();
                 own.push(("snapshot_rows_per_second", (rows - was) as f64 / secs));
             }
             self.copied
@@ -263,7 +258,7 @@ impl Sampler {
     fn add(
         &mut self,
         scope: ChartScope,
-        hour: DateTime<Utc>,
+        hour: Timestamp,
         writer: &str,
         t: u16,
         (own, tables): Values,
@@ -300,8 +295,8 @@ impl Sampler {
     /// [`WRITE_EVERY`] or more after its last write, and one that ended. A written chunk that
     /// ended is dropped; one that can't be written stays for the next call, until
     /// [`UNWRITTEN_KEPT`] after its hour. Returns how many writes failed.
-    pub async fn write(&mut self, now: DateTime<Utc>) -> usize {
-        let every = TimeDelta::from_std(WRITE_EVERY).expect("a minute");
+    pub async fn write(&mut self, now: Timestamp) -> usize {
+        let every = SignedDuration::try_from(WRITE_EVERY).expect("a minute");
         let due: Vec<(String, ChartChunk)> = self
             .open
             .iter()
@@ -339,7 +334,8 @@ impl Sampler {
                 }
             }
         }
-        let kept = TimeDelta::hours(1) + TimeDelta::from_std(UNWRITTEN_KEPT).expect("an hour");
+        let kept = SignedDuration::from_hours(1)
+            + SignedDuration::try_from(UNWRITTEN_KEPT).expect("an hour");
         self.open.retain(|key, o| {
             if !o.ended {
                 true
@@ -360,7 +356,7 @@ impl Sampler {
 
     /// Ends every chunk held and writes each one not yet written, at `now`: what a node that stops
     /// does last. Returns how many writes failed; those chunks stay held.
-    pub async fn finish(&mut self, now: DateTime<Utc>) -> usize {
+    pub async fn finish(&mut self, now: Timestamp) -> usize {
         for open in self.open.values_mut() {
             open.ended = true;
         }
@@ -390,7 +386,7 @@ pub async fn sample_history(
     every.set_missed_tick_behavior(MissedTickBehavior::Delay);
     let mut ticks: u64 = 0;
     let sample = |sampler: &mut Sampler, tables: bool| {
-        let now = Utc::now();
+        let now = Timestamp::now();
         let current: BTreeMap<String, ControllerStatus> = statuses
             .borrow()
             .iter()
@@ -434,7 +430,7 @@ pub async fn expire_history(charts: Arc<Charts>, retention: watch::Receiver<Dura
     tokio::time::sleep(Duration::from_secs(60)).await;
     loop {
         let keep = *retention.borrow();
-        match charts.prune(keep, Utc::now()).await {
+        match charts.prune(keep, Timestamp::now()).await {
             Ok(0) => {}
             Ok(n) => tracing::info!(deleted = n, "expired chart history deleted"),
             Err(e) => tracing::warn!("expired chart history undeleted, tried again later: {e}"),
@@ -445,7 +441,6 @@ pub async fn expire_history(charts: Arc<Charts>, retention: watch::Receiver<Dura
 
 #[cfg(test)]
 mod tests {
-    use chrono::TimeZone;
     use data_avalanche_core::{CommitCost, TableRef};
     use data_avalanche_pipeline::{Phase, SnapshotProgress, TableCommit, WorkerStatus};
     use data_avalanche_state::DocStore;
@@ -455,8 +450,10 @@ mod tests {
     use super::*;
     use crate::test_support::{Fault, Kind, ScriptedStore};
 
-    fn at(h: u32, m: u32, s: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 11, 18, h, m, s).unwrap()
+    fn at(h: i8, m: i8, s: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 11, 18, h, m, s, 0))
+            .unwrap()
     }
 
     fn sampler() -> (Sampler, Arc<Charts>, Arc<ScriptedStore>) {
@@ -472,7 +469,7 @@ mod tests {
 
     /// A running pipeline's status at `now`: 30 s behind, one table with two commits, the slot
     /// holding 4 KiB.
-    fn running(epoch: u64, now: DateTime<Utc>) -> ControllerStatus {
+    fn running(epoch: u64, now: Timestamp) -> ControllerStatus {
         let mut w = WorkerStatus {
             phase: Phase::Streaming,
             retained_bytes: Some(4096),
@@ -489,7 +486,7 @@ mod tests {
                     rows_copied: 0,
                     files: Some(12),
                 },
-                at: now - TimeDelta::seconds(secs),
+                at: now - SignedDuration::from_secs(secs),
                 took: Duration::from_millis(millis),
             });
         }
@@ -497,7 +494,7 @@ mod tests {
             actual: Some(Actual::Running),
             owner_epoch: Some(epoch),
             worker: Some(w),
-            pending_since_micros: Some((now - TimeDelta::seconds(30)).timestamp_micros()),
+            pending_since_micros: Some((now - SignedDuration::from_secs(30)).as_microsecond()),
             ..ControllerStatus::default()
         }
     }
@@ -518,12 +515,12 @@ mod tests {
         }
     }
 
-    async fn stored(charts: &Charts, scope: &ChartScope, now: DateTime<Utc>) -> Vec<ChartChunk> {
+    async fn stored(charts: &Charts, scope: &ChartScope, now: Timestamp) -> Vec<ChartChunk> {
         charts
             .read(
                 scope,
-                now - TimeDelta::hours(2),
-                now + TimeDelta::hours(1),
+                now - SignedDuration::from_hours(2),
+                now + SignedDuration::from_hours(1),
                 now,
             )
             .await
@@ -598,7 +595,7 @@ mod tests {
         assert_eq!((p.kind, p.pipeline.as_deref()), ("samples", Some("orders")));
         assert_eq!(p.data["node"], "node-a");
         assert_eq!(p.data["scope"], "pipeline");
-        assert_eq!(p.data["at"], now.timestamp());
+        assert_eq!(p.data["at"], now.as_second());
         assert_eq!(p.data["series"]["lag_seconds"], 30.0);
         assert_eq!(p.data["tables"]["public.orders"]["files_rewritten"], 4.0);
         let n = &sent[1];
@@ -640,7 +637,7 @@ mod tests {
             s.write(now).await;
             let p = stored(&charts, &ChartScope::Pipeline("orders".into()), now).await;
             writes.push(p[0].series["lag_seconds"].t.len());
-            now += TimeDelta::seconds(15);
+            now += SignedDuration::from_secs(15);
         }
         // Written with the first sample, then a minute later, and a minute after that.
         assert_eq!(writes, [1, 1, 1, 1, 5, 5, 5, 5]);
@@ -726,7 +723,7 @@ mod tests {
         );
         s.write(t4).await;
         let p = stored(&charts, &ChartScope::Pipeline("orders".into()), t4).await;
-        let got: Vec<(DateTime<Utc>, &str, Vec<u16>)> = p
+        let got: Vec<(Timestamp, &str, Vec<u16>)> = p
             .iter()
             .map(|c| (c.hour, c.writer.as_str(), c.series["lag_seconds"].t.clone()))
             .collect();
diff --git a/crates/data-avalanche-cluster/src/jobs.rs b/crates/data-avalanche-cluster/src/jobs.rs
index ebad0e2..52faaa9 100644
--- a/crates/data-avalanche-cluster/src/jobs.rs
+++ b/crates/data-avalanche-cluster/src/jobs.rs
@@ -5,12 +5,12 @@
 
 use std::collections::{BTreeMap, BTreeSet};
 
-use chrono::{DateTime, Utc};
 use data_avalanche_core::TableRef;
 use data_avalanche_state::{
     HaltsDoc, JobTableStatus, KEPT_ENDED_JOBS, PipelineDocs, SnapshotJobDoc, SnapshotStatus,
     StateError, TableSnapshotDoc, Versioned,
 };
+use jiff::Timestamp;
 
 /// What a running job table's documents say of it.
 #[derive(Debug, Clone, PartialEq, Eq)]
@@ -40,7 +40,7 @@ pub(crate) fn progress(
     }
 }
 
-fn apply(job: &mut SnapshotJobDoc, seen: &BTreeMap<TableRef, Progress>, now: DateTime<Utc>) {
+fn apply(job: &mut SnapshotJobDoc, seen: &BTreeMap<TableRef, Progress>, now: Timestamp) {
     // A cancelled job's copies stop at the next start, which ends them: an abandoned document
     // or a `COPY_CANCELLED` halt is then the cancel's, not a failure (D-M13c.2).
     let cancelled = job.cancel.is_some();
@@ -181,7 +181,7 @@ async fn follow(
         let doc = docs.table_snapshot(&t.table).await?.map(|v| v.doc);
         seen.insert(t.table.clone(), progress(&t.table, halts, doc.as_ref()));
     }
-    let now = Utc::now();
+    let now = Timestamp::now();
     let mut next = v.doc.clone();
     apply(&mut next, &seen, now);
     next.settle(now);
@@ -210,6 +210,8 @@ mod tests {
     use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
     use object_store::memory::InMemory;
 
+    use jiff::SignedDuration;
+
     use super::*;
 
     /// A store that, once armed, does the worker's start right after its next `halts.json`
@@ -237,7 +239,7 @@ mod tests {
                         for t in &mut j.tables {
                             t.status = JobTableStatus::Running;
                         }
-                        j.settle(Utc::now());
+                        j.settle(Timestamp::now());
                     })
                     .await
                     .unwrap();
@@ -292,7 +294,7 @@ mod tests {
         let mut running = doc(SnapshotStatus::InProgress);
         running.start_position = Some("pg:0/20".parse().unwrap());
         docs.save_table_snapshot(&running).await.unwrap();
-        let job = SnapshotJobDoc::new("j1".into(), vec![a.clone()], "api".into(), Utc::now());
+        let job = SnapshotJobDoc::new("j1".into(), vec![a.clone()], "api".into(), Timestamp::now());
         docs.create_snapshot_job(&job).await.unwrap();
         let mut jobs = Jobs::default();
         jobs.list(&docs, "p").await;
@@ -326,7 +328,7 @@ mod tests {
             id.into(),
             vec![TableRef::new("public", "a")],
             "api".into(),
-            Utc::now(),
+            Timestamp::now(),
         );
         job.status = JobStatus::Running;
         job.tables[0].status = JobTableStatus::Running;
@@ -341,7 +343,7 @@ mod tests {
         let mut done = doc(SnapshotStatus::Completed);
         done.row_count = Some(3);
         docs.save_table_snapshot(&done).await.unwrap();
-        let before = Utc::now();
+        let before = Timestamp::now();
         let mut jobs = Jobs::default();
         jobs.list(&docs, "p").await;
         let ended = jobs.poll(&docs, "p").await;
@@ -364,7 +366,7 @@ mod tests {
         job.cancel = Some(JobCancel {
             by: "ops".into(),
             role: "operator".into(),
-            at: Utc::now(),
+            at: Timestamp::now(),
             note: None,
         });
         docs.create_snapshot_job(&job).await.unwrap();
@@ -386,8 +388,8 @@ mod tests {
         assert_eq!(j.tables[0].status, JobTableStatus::Running, "{j:?}");
         // The start ends it.
         docs.update_snapshot_job("j1", |j| {
-            j.tables[0].end(JobTableStatus::Cancelled, None, Utc::now());
-            j.settle(Utc::now());
+            j.tables[0].end(JobTableStatus::Cancelled, None, Timestamp::now());
+            j.settle(Timestamp::now());
         })
         .await
         .unwrap();
@@ -405,8 +407,8 @@ mod tests {
         let mut jobs = Jobs::default();
         jobs.list(&docs, "p").await;
         docs.update_snapshot_job("j1", |j| {
-            j.tables[0].end(JobTableStatus::Cancelled, None, Utc::now());
-            j.settle(Utc::now());
+            j.tables[0].end(JobTableStatus::Cancelled, None, Timestamp::now());
+            j.settle(Timestamp::now());
         })
         .await
         .unwrap();
@@ -423,15 +425,16 @@ mod tests {
     async fn a_job_that_ends_prunes_the_oldest_ended_jobs() {
         let (_, docs) = starting();
         let a = TableRef::new("public", "a");
-        let t0 = Utc::now() - chrono::Duration::days(1);
+        let t0 = Timestamp::now() - SignedDuration::from_hours(24);
         for i in 0..KEPT_ENDED_JOBS {
             let mut old =
                 SnapshotJobDoc::new(format!("old-{i:03}"), vec![a.clone()], "api".into(), t0);
             old.status = JobStatus::Completed;
-            old.finished_at = Some(t0 + chrono::Duration::seconds(i as i64));
+            old.finished_at = Some(t0 + SignedDuration::from_secs(i as i64));
             docs.create_snapshot_job(&old).await.unwrap();
         }
-        let mut job = SnapshotJobDoc::new("j1".into(), vec![a.clone()], "api".into(), Utc::now());
+        let mut job =
+            SnapshotJobDoc::new("j1".into(), vec![a.clone()], "api".into(), Timestamp::now());
         job.status = JobStatus::Running;
         job.tables[0].status = JobTableStatus::Running;
         docs.create_snapshot_job(&job).await.unwrap();
diff --git a/crates/data-avalanche-cluster/src/lease.rs b/crates/data-avalanche-cluster/src/lease.rs
index 436a7fb..71e651b 100644
--- a/crates/data-avalanche-cluster/src/lease.rs
+++ b/crates/data-avalanche-cluster/src/lease.rs
@@ -6,12 +6,12 @@
 use std::sync::Arc;
 use std::time::Duration;
 
-use chrono::Utc;
 use data_avalanche_config::Cluster;
 use data_avalanche_pipeline::{Backoff, CommitGuard};
 use data_avalanche_state::{Holder, LeaseDoc, Leases, StateError, Versioned};
 use data_avalanche_storage::StoreError;
 use data_avalanche_telemetry::{LeaseState, PipelineMetrics, RenewFailure};
+use jiff::Timestamp;
 use tokio::sync::{oneshot, watch};
 use tokio::task::JoinHandle;
 use tokio::time::Instant;
@@ -217,7 +217,7 @@ impl Renewer {
             let attempt = tokio::time::timeout_at(deadline, async {
                 self.observe_if(unknown).await?;
                 self.leases
-                    .renew(&self.lease, Utc::now())
+                    .renew(&self.lease, Timestamp::now())
                     .await
                     .map_err(Failure::from)
             })
@@ -365,7 +365,10 @@ mod tests {
         let stored = leases(&store).observe("p").await.unwrap().unwrap();
         assert_ne!(stored.version, first);
         assert_eq!(stored, last, "the stop hands back the lease as stored");
-        leases(&store).release(&last, Utc::now()).await.unwrap();
+        leases(&store)
+            .release(&last, Timestamp::now())
+            .await
+            .unwrap();
     }
 
     #[tokio::test(start_paused = true)]
@@ -432,7 +435,7 @@ mod tests {
         let lease = acquired(&ls, "a").await;
         let (run, _m) = start(&store, lease);
         let seen = ls.observe("p").await.unwrap().unwrap();
-        ls.take_over(&seen, &holder("b"), timing().duration, Utc::now())
+        ls.take_over(&seen, &holder("b"), timing().duration, Timestamp::now())
             .await
             .unwrap();
         advance(5_010).await;
@@ -486,7 +489,7 @@ mod tests {
         advance(5_010).await;
         assert_eq!(run.guard.state(), RenewState::Degraded);
         let seen = ls.observe("p").await.unwrap().unwrap();
-        ls.take_over(&seen, &holder("b"), timing().duration, Utc::now())
+        ls.take_over(&seen, &holder("b"), timing().duration, Timestamp::now())
             .await
             .unwrap();
         advance(1_000).await;
diff --git a/crates/data-avalanche-cluster/src/live.rs b/crates/data-avalanche-cluster/src/live.rs
index 26b4f88..7988d4f 100644
--- a/crates/data-avalanche-cluster/src/live.rs
+++ b/crates/data-avalanche-cluster/src/live.rs
@@ -127,8 +127,8 @@ impl Feed {
 
 #[cfg(test)]
 mod tests {
-    use chrono::Utc;
     use data_avalanche_state::EventSeverity;
+    use jiff::Timestamp;
 
     use super::*;
 
@@ -205,7 +205,7 @@ mod tests {
     #[test]
     fn an_event_is_sent_as_the_events_list_it() {
         let mut e = EventDoc::new(
-            Utc::now(),
+            Timestamp::now(),
             "node-a",
             "action.pipeline.pause",
             EventSeverity::Info,
diff --git a/crates/data-avalanche-cluster/src/reconciler.rs b/crates/data-avalanche-cluster/src/reconciler.rs
index 27571cd..8910e34 100644
--- a/crates/data-avalanche-cluster/src/reconciler.rs
+++ b/crates/data-avalanche-cluster/src/reconciler.rs
@@ -895,7 +895,7 @@ mod tests {
         // (15 s); `p`'s lease is free, claimed at once, and its Phase 0 takes the permit.
         let n0 = crate::test_support::holder("n0");
         leases(&store)
-            .acquire("q", &n0, Duration::from_secs(1), chrono::Utc::now())
+            .acquire("q", &n0, Duration::from_secs(1), jiff::Timestamp::now())
             .await
             .unwrap();
         let (_, view) = watch::channel(alone("n1"));
@@ -1450,7 +1450,7 @@ mod tests {
                 "x",
                 &crate::test_support::holder("n9"),
                 timing().duration,
-                chrono::Utc::now(),
+                jiff::Timestamp::now(),
             )
             .await
             .unwrap();
diff --git a/crates/data-avalanche-cluster/src/test_support.rs b/crates/data-avalanche-cluster/src/test_support.rs
index 1881aea..1991643 100644
--- a/crates/data-avalanche-cluster/src/test_support.rs
+++ b/crates/data-avalanche-cluster/src/test_support.rs
@@ -8,10 +8,10 @@ use std::time::Duration;
 
 use async_trait::async_trait;
 use bytes::Bytes;
-use chrono::Utc;
 use data_avalanche_state::{Acquired, DocStore, Holder, LeaseDoc, Leases, Removals, Versioned};
 use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
 use data_avalanche_telemetry::{Metrics, PipelineLabels, PipelineMetrics};
+use jiff::Timestamp;
 use object_store::memory::InMemory;
 
 use crate::LeaseTiming;
@@ -243,7 +243,7 @@ pub(crate) fn tombstone(id: &str) -> data_avalanche_state::RemovalDoc {
         pipeline_id: id.into(),
         generation: 1,
         hash: "blake3:00".into(),
-        removed_at: Utc::now(),
+        removed_at: Timestamp::now(),
         done_at: None,
         records: 0,
     }
@@ -295,7 +295,7 @@ pub(crate) fn removed_with(
 
 pub(crate) async fn acquired(leases: &Leases, node: &str) -> Versioned<LeaseDoc> {
     match leases
-        .acquire("p", &holder(node), timing().duration, Utc::now())
+        .acquire("p", &holder(node), timing().duration, Timestamp::now())
         .await
         .expect("acquired")
     {
@@ -874,7 +874,7 @@ impl TestCluster {
         let ids: Vec<&str> = self.ids.iter().map(String::as_str).collect();
         let (first, _) = self
             .generations
-            .bootstrap_or_adopt(&config_text(&ids), name, Utc::now())
+            .bootstrap_or_adopt(&config_text(&ids), name, Timestamp::now())
             .await
             .expect("a config generation");
         let key = data_avalanche_config::FingerprintKey::from_bytes([1; 32]);
```

The API crate: its times, its parsing of `since` and `until`:

```diff
diff --git a/crates/data-avalanche-api/Cargo.toml b/crates/data-avalanche-api/Cargo.toml
index d34f33f..1b66a83 100644
--- a/crates/data-avalanche-api/Cargo.toml
+++ b/crates/data-avalanche-api/Cargo.toml
@@ -15,7 +15,7 @@ aws-lc-rs.workspace = true
 axum.workspace = true
 base64.workspace = true
 blake3.workspace = true
-chrono.workspace = true
+jiff.workspace = true
 data-avalanche-cluster.workspace = true
 data-avalanche-config.workspace = true
 data-avalanche-core.workspace = true
diff --git a/crates/data-avalanche-api/src/actions.rs b/crates/data-avalanche-api/src/actions.rs
index b2cf5f2..9fa9921 100644
--- a/crates/data-avalanche-api/src/actions.rs
+++ b/crates/data-avalanche-api/src/actions.rs
@@ -452,7 +452,7 @@ mod tests {
                     incarnation: 1,
                 },
                 Duration::from_secs(30),
-                chrono::Utc::now(),
+                jiff::Timestamp::now(),
             )
             .await
             .unwrap();
@@ -490,10 +490,10 @@ mod tests {
             "orders~0123456789".into(),
             vec![data_avalanche_core::TableRef::new("public", "orders")],
             "ops".into(),
-            chrono::Utc::now(),
+            jiff::Timestamp::now(),
         );
         job.tables[0].status = data_avalanche_state::JobTableStatus::Failed;
-        job.settle(chrono::Utc::now());
+        job.settle(jiff::Timestamp::now());
         docs.create_snapshot_job(&job).await.unwrap();
         lone.leases
             .acquire(
@@ -503,7 +503,7 @@ mod tests {
                     incarnation: 1,
                 },
                 Duration::from_secs(30),
-                chrono::Utc::now(),
+                jiff::Timestamp::now(),
             )
             .await
             .unwrap();
diff --git a/crates/data-avalanche-api/src/auth.rs b/crates/data-avalanche-api/src/auth.rs
index 3cd5593..7fe4df3 100644
--- a/crates/data-avalanche-api/src/auth.rs
+++ b/crates/data-avalanche-api/src/auth.rs
@@ -21,10 +21,10 @@ use axum::http::header::{AUTHORIZATION, COOKIE};
 use axum::http::{HeaderMap, HeaderValue};
 use base64::Engine;
 use base64::engine::general_purpose::STANDARD;
-use chrono::{DateTime, SecondsFormat, Utc};
 use data_avalanche_config::{
     Api as ApiConfig, ApiAuth, ApiOauth2, Console, Credentials, Role, Secret,
 };
+use jiff::{SignedDuration, Timestamp};
 use jsonwebtoken::jwk::JwkSet;
 use jsonwebtoken::{AlgorithmFamily, DecodingKey, Validation, decode, decode_header};
 use serde_json::Value;
@@ -71,7 +71,7 @@ pub struct Principal {
     pub role: Role,
     /// When its credentials stop verifying: a token's `exp`, a session's end (the earlier of
     /// the two for an `oauth2` session). `None`: they don't expire (basic credentials, `none`).
-    pub expires: Option<DateTime<Utc>>,
+    pub expires: Option<Timestamp>,
 }
 
 /// A caller verified, with the session that verified them, if one did.
@@ -205,9 +205,9 @@ impl Sessions {
     }
 
     /// When a session signed in at `signed_in` (Unix seconds) ends.
-    pub(crate) fn ends(&self, signed_in: i64) -> DateTime<Utc> {
-        DateTime::from_timestamp(signed_in, 0).unwrap_or_default()
-            + chrono::Duration::from_std(self.ttl).unwrap_or_default()
+    pub(crate) fn ends(&self, signed_in: i64) -> Timestamp {
+        Timestamp::from_second(signed_in).ok().unwrap_or_default()
+            + SignedDuration::try_from(self.ttl).unwrap_or_default()
     }
 }
 
@@ -410,7 +410,7 @@ impl Auth {
             && let Some(sessions) = &sessions
             && let Some(opened) = Session::of(headers, &sessions.sealer)
         {
-            return session(&mode, sessions, opened, Utc::now()).await;
+            return session(&mode, sessions, opened, Timestamp::now()).await;
         }
         let principal = match &*mode {
             Mode::Open => Ok(Principal {
@@ -499,7 +499,7 @@ async fn session(
     mode: &Mode,
     sessions: &Sessions,
     opened: Result<Session, Unsealed>,
-    now: DateTime<Utc>,
+    now: Timestamp,
 ) -> Result<Verified, Denied> {
     let challenge = match mode {
         Mode::Basic(_) => BASIC,
@@ -512,7 +512,7 @@ async fn session(
             challenge,
             format!(
                 "the session expired at {} ({} after sign-in)",
-                ends.to_rfc3339_opts(SecondsFormat::Secs, true),
+                ends.strftime("%Y-%m-%dT%H:%M:%SZ"),
                 span(sessions.ttl)
             ),
         ));
@@ -688,7 +688,7 @@ impl Verifier {
         let expires = claims
             .get("exp")
             .and_then(Value::as_i64)
-            .and_then(|exp| DateTime::from_timestamp(exp, 0));
+            .and_then(|exp| Timestamp::from_second(exp).ok());
         let carried = roles(&claims, &self.roles_claim);
         let Some(role) = carried.iter().filter_map(|r| map(&self.mapping, r)).max() else {
             let carried = if carried.is_empty() {
@@ -1560,7 +1560,7 @@ mod tests {
     #[tokio::test]
     async fn a_basic_session_verifies_on_every_node_with_the_key() {
         let session = basic_session("s3cret", Duration::from_secs(60));
-        let ends = DateTime::from_timestamp(session.signed_in, 0).unwrap() + HOUR;
+        let ends = Timestamp::from_second(session.signed_in).unwrap() + HOUR;
         let cookie = with_cookie(&format!("theme=dark; {}", session_cookie(&session)));
         for _node in 0..2 {
             let auth = Auth::new(&basic_api("s3cret"), &sessions(HOUR));
@@ -1594,12 +1594,12 @@ mod tests {
         let auth = Auth::new(&basic_api("s3cret"), &sessions(8 * HOUR));
         let old = basic_session("s3cret", 8 * HOUR + Duration::from_secs(1));
         let why = denied_401(auth.verify(&with_cookie(&session_cookie(&old))).await);
-        let ends = DateTime::from_timestamp(old.signed_in, 0).unwrap() + 8 * HOUR;
+        let ends = Timestamp::from_second(old.signed_in).unwrap() + 8 * HOUR;
         assert_eq!(
             why,
             format!(
                 "the session expired at {} (8 h after sign-in)",
-                ends.to_rfc3339_opts(SecondsFormat::Secs, true)
+                ends.strftime("%Y-%m-%dT%H:%M:%SZ")
             )
         );
         // A shorter `session_ttl`, reloaded, ends older sessions at once.
@@ -1673,7 +1673,7 @@ mod tests {
                     access: idp.sign("k1", claims),
                     refresh: None,
                 },
-                Utc::now().timestamp() - 60,
+                Timestamp::now().as_second() - 60,
             )
         };
         let mut claims = idp.claims(json!(["operator"]));
@@ -1686,7 +1686,7 @@ mod tests {
             (
                 "alice.smith",
                 Role::Operator,
-                DateTime::from_timestamp(exp, 0)
+                Timestamp::from_second(exp).ok()
             ),
             "the token's expiry, before the session's"
         );
@@ -1696,12 +1696,12 @@ mod tests {
             &sessions(Duration::from_secs(300)),
         );
         let s = session_of(&claims);
-        let ends = DateTime::from_timestamp(s.signed_in + 300, 0);
+        let ends = Timestamp::from_second(s.signed_in + 300).ok();
         let p = short.verify(&with_cookie(&session_cookie(&s))).await;
         assert_eq!(p.unwrap().expires, ends);
         // A token expired (past the verifier's minute of leeway) or with no role mapped.
         let mut expired = claims.clone();
-        expired["exp"] = json!(Utc::now().timestamp() - 120);
+        expired["exp"] = json!(Timestamp::now().as_second() - 120);
         let why = denied_401(
             auth.verify(&with_cookie(&session_cookie(&session_of(&expired))))
                 .await,
diff --git a/crates/data-avalanche-api/src/cluster.rs b/crates/data-avalanche-api/src/cluster.rs
index f43a66e..ff11137 100644
--- a/crates/data-avalanche-api/src/cluster.rs
+++ b/crates/data-avalanche-api/src/cluster.rs
@@ -9,6 +9,7 @@ use axum::extract::State;
 use axum::http::StatusCode;
 use axum::response::Response;
 use data_avalanche_cluster::{Phase, Ring};
+use jiff::SignedDuration;
 use serde_json::{Value, json};
 use tokio::sync::watch;
 
@@ -84,7 +85,7 @@ pub(crate) async fn status(State(api): State<Api>) -> Response {
                 // A member's incarnation is when its process started (ms since the epoch).
                 "started_at": i64::try_from(m.incarnation)
                     .ok()
-                    .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis),
+                    .and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok()),
             })
         })
         .collect();
@@ -118,7 +119,7 @@ pub(crate) async fn status(State(api): State<Api>) -> Response {
                 .as_ref()
                 .map(|l| liveness(&members, l) == Liveness::Stale),
             "expires_at": lease.as_ref().map(|l| {
-                l.renewed_at + chrono::Duration::milliseconds(
+                l.renewed_at + SignedDuration::from_millis(
                     i64::try_from(l.lease_duration_ms).unwrap_or(i64::MAX),
                 )
             }),
@@ -243,8 +244,8 @@ fn attention(a: &data_avalanche_config::Attention) -> Value {
 mod tests {
     use std::time::Duration;
 
-    use chrono::Utc;
     use data_avalanche_state::Holder;
+    use jiff::Timestamp;
 
     use super::*;
     use crate::test_support::{CONFIG, api, json_of, lone, open, serve};
@@ -315,7 +316,7 @@ mod tests {
             incarnation: 1,
         };
         lone.leases
-            .acquire("orders", &holder, Duration::from_secs(30), Utc::now())
+            .acquire("orders", &holder, Duration::from_secs(30), Timestamp::now())
             .await
             .unwrap();
         let v = json_of(addr, "GET", "/v1/cluster/status").await.1;
@@ -330,10 +331,10 @@ mod tests {
             (&json!("node-b"), &json!(1), &json!(true), &json!("node-a")),
             "held away from its owner: {p}"
         );
-        let expires: chrono::DateTime<Utc> = p["expires_at"].as_str().unwrap().parse().unwrap();
-        let left = expires - Utc::now();
+        let expires: Timestamp = p["expires_at"].as_str().unwrap().parse().unwrap();
+        let left = expires - Timestamp::now();
         assert!(
-            left > chrono::Duration::seconds(25) && left <= chrono::Duration::seconds(30),
+            left > SignedDuration::from_secs(25) && left <= SignedDuration::from_secs(30),
             "{left}"
         );
     }
@@ -353,7 +354,7 @@ mod tests {
             (200, json!({ "removals": [] }))
         );
 
-        let at = |s: &str| s.parse::<chrono::DateTime<Utc>>().unwrap();
+        let at = |s: &str| s.parse::<Timestamp>().unwrap();
         for (id, removed_at) in [
             ("payments", "2026-11-26T10:05:00Z"),
             ("billing", "2026-11-26T10:00:00Z"),
diff --git a/crates/data-avalanche-api/src/console.rs b/crates/data-avalanche-api/src/console.rs
index 306addc..f341af2 100644
--- a/crates/data-avalanche-api/src/console.rs
+++ b/crates/data-avalanche-api/src/console.rs
@@ -19,8 +19,8 @@ use axum::middleware::{Next, from_fn_with_state};
 use axum::response::{IntoResponse, Response};
 use axum::routing::{get, post};
 use axum::{Extension, Router};
-use chrono::{SecondsFormat, Utc};
 use data_avalanche_config::ApiAuth;
+use jiff::Timestamp;
 use serde_json::{Value, json};
 
 use crate::auth::{BEARER, Denied, SESSION, Sessions, SignIn, Verified};
@@ -500,7 +500,7 @@ async fn sign_in(
             user: field("user").to_owned(),
             fingerprint: sessions.sealer.fingerprint(field("password")),
         },
-        Utc::now().timestamp(),
+        Timestamp::now().as_second(),
     );
     match session_cookies(&session, sessions) {
         Ok(cookies) => with_cookies(see_other(&next), cookies),
@@ -520,7 +520,7 @@ pub(crate) fn session_cookies(
     sessions: &Sessions,
 ) -> Result<Vec<String>, TooLong> {
     // In whole seconds: a session starts on one.
-    let left = sessions.ends(session.signed_in).timestamp() - Utc::now().timestamp();
+    let left = sessions.ends(session.signed_in).as_second() - Timestamp::now().as_second();
     let left = u64::try_from(left).unwrap_or_default();
     session.cookies(&sessions.sealer, left + KEPT_AFTER.as_secs())
 }
@@ -581,7 +581,7 @@ async fn session(
 
 /// The caller as `GET /ui/session` describes them.
 pub(crate) fn session_json(sign_in: &SignIn, v: Verified) -> Value {
-    let at = |t: chrono::DateTime<Utc>| t.to_rfc3339_opts(SecondsFormat::Secs, true);
+    let at = |t: Timestamp| t.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();
     json!({
         "name": v.principal.name,
         "role": v.principal.role,
@@ -590,7 +590,7 @@ pub(crate) fn session_json(sign_in: &SignIn, v: Verified) -> Value {
         "signed_in": v
             .session
             .as_ref()
-            .and_then(|s| chrono::DateTime::from_timestamp(s.signed_in, 0))
+            .and_then(|s| Timestamp::from_second(s.signed_in).ok())
             .map(at),
         "csrf": v.session.map(|s| s.csrf),
     })
diff --git a/crates/data-avalanche-api/src/events.rs b/crates/data-avalanche-api/src/events.rs
index eadffcd..f30e09e 100644
--- a/crates/data-avalanche-api/src/events.rs
+++ b/crates/data-avalanche-api/src/events.rs
@@ -4,8 +4,8 @@
 use axum::extract::{RawQuery, State};
 use axum::http::StatusCode;
 use axum::response::Response;
-use chrono::{DateTime, Utc};
 use data_avalanche_state::{EventQuery, MAX_EVENTS, StateError};
+use jiff::Timestamp;
 use serde_json::json;
 
 use crate::{Api, Failure, body, starting};
@@ -32,15 +32,13 @@ pub const PARAMETERS: &[(&str, &str)] = &[
 /// The default page.
 pub(crate) const DEFAULT_LIMIT: usize = 100;
 
-pub(crate) fn time(name: &str, value: &str) -> Result<DateTime<Utc>, Failure> {
-    DateTime::parse_from_rfc3339(value)
-        .map(|t| t.with_timezone(&Utc))
-        .map_err(|e| {
-            Failure::new(
-                StatusCode::BAD_REQUEST,
-                format!("{name} is an RFC 3339 time (2026-11-14T13:55:00Z): {e}"),
-            )
-        })
+pub(crate) fn time(name: &str, value: &str) -> Result<Timestamp, Failure> {
+    value.parse::<Timestamp>().map_err(|e| {
+        Failure::new(
+            StatusCode::BAD_REQUEST,
+            format!("{name} is an RFC 3339 time (2026-11-14T13:55:00Z): {e}"),
+        )
+    })
 }
 
 /// The query of `params`, each once but `kind`.
@@ -148,7 +146,6 @@ fn unreadable(e: &StateError) -> Response {
 
 #[cfg(test)]
 mod tests {
-    use chrono::TimeZone;
     use data_avalanche_state::{Actor, EventSeverity};
 
     use data_avalanche_state::EventDoc;
@@ -157,8 +154,10 @@ mod tests {
     use super::*;
     use crate::test_support::{CONFIG, api, json_of, lone, open, serve};
 
-    fn at(h: u32, m: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 11, 14, h, m, 0).unwrap()
+    fn at(h: i8, m: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 11, 14, h, m, 0, 0))
+            .unwrap()
     }
 
     #[test]
diff --git a/crates/data-avalanche-api/src/generations.rs b/crates/data-avalanche-api/src/generations.rs
index aeddd09..6ee5129 100644
--- a/crates/data-avalanche-api/src/generations.rs
+++ b/crates/data-avalanche-api/src/generations.rs
@@ -289,7 +289,7 @@ mod tests {
         for i in 0..FINGERPRINT_READS + 4 {
             let text = format!("{CONFIG}# {i}\n");
             base = g
-                .publish(&base, &text, "node-a", chrono::Utc::now())
+                .publish(&base, &text, "node-a", jiff::Timestamp::now())
                 .await
                 .unwrap()
                 .pointer;
diff --git a/crates/data-avalanche-api/src/history.rs b/crates/data-avalanche-api/src/history.rs
index 11cb7b9..7f222ee 100644
--- a/crates/data-avalanche-api/src/history.rs
+++ b/crates/data-avalanche-api/src/history.rs
@@ -6,13 +6,13 @@
 use axum::extract::{RawQuery, State};
 use axum::http::StatusCode;
 use axum::response::Response;
-use chrono::{DateTime, TimeDelta, Utc};
 use data_avalanche_config::{Pipeline, Prometheus, ResolvedConfig};
 use data_avalanche_core::TableRef;
 use data_avalanche_state::{
     ChartChunk, ChartScope, Fold, SERIES, Series, SeriesScope, StateError, series_of,
 };
 use futures_util::{StreamExt, TryStreamExt, stream};
+use jiff::{SignedDuration, Timestamp};
 use serde_json::{Value, json};
 use std::sync::Arc;
 
@@ -51,7 +51,7 @@ pub const PARAMETERS: &[(&str, &str)] = &[
 pub const MAX_POINTS: i64 = 1440;
 
 /// The longest range a query asks.
-pub const MAX_SPAN: TimeDelta = TimeDelta::days(31);
+pub const MAX_SPAN: SignedDuration = SignedDuration::from_hours(24 * 31);
 
 /// What a query asks the series of.
 #[derive(Debug)]
@@ -68,8 +68,8 @@ enum Asked {
 struct Query {
     asked: Asked,
     series: Vec<&'static Series>,
-    since: DateTime<Utc>,
-    until: DateTime<Utc>,
+    since: Timestamp,
+    until: Timestamp,
     /// Seconds between points.
     step: i64,
 }
@@ -82,7 +82,7 @@ fn bad(error: impl Into<String>) -> Failure {
 fn query(
     params: &[(String, String)],
     config: &ResolvedConfig,
-    now: DateTime<Utc>,
+    now: Timestamp,
 ) -> Result<Query, Failure> {
     let mut given = std::collections::BTreeMap::new();
     for (name, value) in params {
@@ -201,7 +201,7 @@ fn query(
     };
     let since = match given.get("since") {
         Some(v) => time("since", v)?,
-        None => until - TimeDelta::hours(1),
+        None => until - SignedDuration::from_hours(1),
     };
     if since >= until {
         return Err(bad("since is before until, and until isn't past now"));
@@ -209,10 +209,10 @@ fn query(
     if until - since > MAX_SPAN {
         return Err(bad(format!(
             "the range is at most {} days",
-            MAX_SPAN.num_days()
+            MAX_SPAN.as_hours() / 24
         )));
     }
-    let span = (until - since).num_seconds().max(1);
+    let span = (until - since).as_secs().max(1);
     let native = series
         .iter()
         .map(|s| i64::try_from(s.every.as_secs()).unwrap_or(i64::MAX))
@@ -246,11 +246,11 @@ fn points(
     chunks: &[Arc<ChartChunk>],
     table: Option<&str>,
     s: &Series,
-    from: DateTime<Utc>,
-    until: DateTime<Utc>,
+    from: Timestamp,
+    until: Timestamp,
     step: i64,
 ) -> Vec<(i64, f64)> {
-    let (from, until) = (from.timestamp(), until.timestamp());
+    let (from, until) = (from.as_second(), until.as_second());
     let mut samples: Vec<(i64, f64)> = chunks
         .iter()
         .filter_map(|c| {
@@ -258,7 +258,7 @@ fn points(
                 None => c.series.get(s.name),
                 Some(t) => c.tables.get(t).and_then(|t| t.get(s.name)),
             };
-            series.map(|p| (c.hour.timestamp(), p))
+            series.map(|p| (c.hour.as_second(), p))
         })
         .flat_map(|(hour, p)| p.iter().map(move |(t, v)| (hour + i64::from(t), v)))
         .filter(|(t, v)| (from..until).contains(t) && v.is_finite())
@@ -304,9 +304,9 @@ fn series_json(who: Value, s: &Series, points: &[(i64, f64)]) -> Value {
 async fn chunks(
     node: &Node,
     scope: ChartScope,
-    from: DateTime<Utc>,
-    until: DateTime<Utc>,
-    now: DateTime<Utc>,
+    from: Timestamp,
+    until: Timestamp,
+    now: Timestamp,
 ) -> Result<Vec<Arc<ChartChunk>>, StateError> {
     if from >= until {
         return Ok(Vec::new());
@@ -318,8 +318,8 @@ async fn chunks(
 async fn answer(
     node: &Node,
     q: &Query,
-    kept_since: DateTime<Utc>,
-    now: DateTime<Utc>,
+    kept_since: Timestamp,
+    now: Timestamp,
 ) -> Result<Vec<Value>, StateError> {
     let from = q.since.max(kept_since);
     let fold = |who: Value, chunks: &[Arc<ChartChunk>], table: Option<&str>| {
@@ -370,9 +370,9 @@ async fn answer(
 async fn pipelines_chunks(
     node: &Node,
     ps: &[Pipeline],
-    from: DateTime<Utc>,
-    until: DateTime<Utc>,
-    now: DateTime<Utc>,
+    from: Timestamp,
+    until: Timestamp,
+    now: Timestamp,
 ) -> Result<Vec<Vec<Arc<ChartChunk>>>, StateError> {
     let scopes: Vec<ChartScope> = ps
         .iter()
@@ -403,13 +403,13 @@ pub(crate) async fn read(State(api): State<Api>, RawQuery(raw): RawQuery) -> Res
             .into_owned()
             .collect();
     let config = node.coordinator.config().await;
-    let now = Utc::now();
+    let now = Timestamp::now();
     let q = match query(&params, &config, now) {
         Ok(q) => q,
         Err(f) => return f.into(),
     };
     let retention = config.globals.console.history.retention;
-    let kept_since = now - TimeDelta::from_std(retention).unwrap_or(MAX_SPAN);
+    let kept_since = now - SignedDuration::try_from(retention).unwrap_or(MAX_SPAN);
     let mut series = match answer(node, &q, kept_since, now).await {
         Ok(series) => series,
         Err(e) => {
@@ -452,7 +452,7 @@ async fn older(
     node: &Node,
     prometheus: &Prometheus,
     q: &Query,
-    kept_since: DateTime<Utc>,
+    kept_since: Timestamp,
     series: &mut [Value],
 ) {
     let Asked::Pipelines(ps) = &q.asked else {
@@ -465,12 +465,12 @@ async fn older(
         return;
     }
     let names: Vec<String> = ps.iter().map(|p| p.name.clone()).collect();
-    let start = q.since.timestamp().div_euclid(q.step) * q.step;
+    let start = q.since.as_second().div_euclid(q.step) * q.step;
     // A point's step must end by `kept_since`: the step it begins is the history's.
-    let last = kept_since.timestamp().div_euclid(q.step) * q.step - q.step;
+    let last = kept_since.as_second().div_euclid(q.step) * q.step - q.step;
     let (Some(start_at), Some(end_at)) = (
-        DateTime::from_timestamp(start, 0),
-        DateTime::from_timestamp(last.min(q.until.timestamp()), 0),
+        Timestamp::from_second(start).ok(),
+        Timestamp::from_second(last.min(q.until.as_second())).ok(),
     ) else {
         return;
     };
@@ -482,9 +482,9 @@ async fn older(
     // step later and stands at its step's start, as the history's points do. Asked to the step
     // `until` falls in, though only the steps up to `last` are kept: a pipeline younger than the
     // retention has series only there, and is one the labels match.
-    let step = TimeDelta::seconds(q.step);
+    let step = SignedDuration::from_secs(q.step);
     let Some(until_at) =
-        DateTime::from_timestamp(q.until.timestamp().div_euclid(q.step) * q.step, 0)
+        Timestamp::from_second(q.until.as_second().div_euclid(q.step) * q.step).ok()
     else {
         return;
     };
@@ -529,7 +529,7 @@ async fn older(
         }
     };
     node.prometheus.record(Outcome {
-        at: Utc::now(),
+        at: Timestamp::now(),
         error: read.as_ref().err().cloned(),
     });
     let Ok(read) = read else {
@@ -564,7 +564,6 @@ async fn older(
 
 #[cfg(test)]
 mod tests {
-    use chrono::{DurationRound, TimeZone};
     use data_avalanche_state::{Charts, DocStore, Points};
     use data_avalanche_storage::ObjectStoreVersioned;
     use object_store::memory::InMemory;
@@ -585,8 +584,10 @@ mod tests {
             .collect()
     }
 
-    fn at(h: u32, m: u32, s: u32) -> DateTime<Utc> {
-        Utc.with_ymd_and_hms(2026, 11, 18, h, m, s).unwrap()
+    fn at(h: i8, m: i8, s: i8) -> Timestamp {
+        jiff::tz::Offset::UTC
+            .to_timestamp(jiff::civil::datetime(2026, 11, 18, h, m, s, 0))
+            .unwrap()
     }
 
     #[test]
@@ -684,7 +685,7 @@ mod tests {
         }
     }
 
-    fn chunk(scope: ChartScope, hour: DateTime<Utc>, writer: &str) -> ChartChunk {
+    fn chunk(scope: ChartScope, hour: Timestamp, writer: &str) -> ChartChunk {
         ChartChunk::new(scope, hour, writer)
     }
 
@@ -711,7 +712,7 @@ mod tests {
             .insert("lag_seconds".into(), pts(&[(45, 1.0), (60, 7.0)]));
         let chunks = [Arc::new(a), Arc::new(b)];
         let lag = series_of(SeriesScope::Pipeline, "lag_seconds").unwrap();
-        let base = at(9, 0, 0).timestamp();
+        let base = at(9, 0, 0).as_second();
         assert_eq!(
             points(&chunks, None, lag, at(9, 0, 0), at(10, 0, 0), 15),
             [
@@ -749,13 +750,16 @@ mod tests {
         let charts = Arc::new(Charts::new(DocStore::new(Arc::new(
             ObjectStoreVersioned::new(Arc::new(InMemory::new()), "g").unwrap(),
         ))));
-        let now = Utc::now();
-        let hour = now.duration_trunc(TimeDelta::hours(1)).unwrap();
-        let offset = |t: DateTime<Utc>| u16::try_from((t - hour).num_seconds()).unwrap();
+        let now = Timestamp::now();
+        let hour = data_avalanche_state::hour_of(now);
+        let offset = |t: Timestamp| u16::try_from((t - hour).as_secs()).unwrap();
         // Two samples within the last minute of the current hour, or of the hour before.
-        let (t1, t2) = (now - TimeDelta::seconds(40), now - TimeDelta::seconds(25));
+        let (t1, t2) = (
+            now - SignedDuration::from_secs(40),
+            now - SignedDuration::from_secs(25),
+        );
         let hour = if t1 < hour {
-            hour - TimeDelta::hours(1)
+            hour - SignedDuration::from_hours(1)
         } else {
             hour
         };
@@ -820,15 +824,15 @@ mod tests {
     #[tokio::test]
     async fn every_table_s_series_are_read_at_once() {
         let (addr, lone, _dir) = served("http://127.0.0.1:1", open()).await;
-        let now = Utc::now();
-        let hour = now.duration_trunc(TimeDelta::hours(1)).unwrap();
-        let t = now - TimeDelta::seconds(30);
+        let now = Timestamp::now();
+        let hour = data_avalanche_state::hour_of(now);
+        let t = now - SignedDuration::from_secs(30);
         let hour = if t < hour {
-            hour - TimeDelta::hours(1)
+            hour - SignedDuration::from_hours(1)
         } else {
             hour
         };
-        let offset = u16::try_from((t - hour).num_seconds()).unwrap();
+        let offset = u16::try_from((t - hour).as_secs()).unwrap();
         let mut p = chunk(ChartScope::Pipeline("orders".into()), hour, "e1");
         p.series.insert("lag_seconds".into(), pts(&[(offset, 3.0)]));
         for (table, n) in [("public.orders", 120.0), ("public.items", 7.0)] {
@@ -876,15 +880,15 @@ mod tests {
         let a = api(open());
         a.node.set(lone.node.clone()).unwrap();
         let addr = serve(a).await;
-        let now = Utc::now();
-        let hour = now.duration_trunc(TimeDelta::hours(1)).unwrap();
-        let t = now - TimeDelta::seconds(30);
+        let now = Timestamp::now();
+        let hour = data_avalanche_state::hour_of(now);
+        let t = now - SignedDuration::from_secs(30);
         let hour = if t < hour {
-            hour - TimeDelta::hours(1)
+            hour - SignedDuration::from_hours(1)
         } else {
             hour
         };
-        let offset = u16::try_from((t - hour).num_seconds()).unwrap();
+        let offset = u16::try_from((t - hour).as_secs()).unwrap();
         let mut chunks = Vec::new();
         for (pipeline, table, n) in [
             ("orders", "public.orders", 120.0),
@@ -920,13 +924,15 @@ mod tests {
     #[tokio::test]
     async fn nothing_older_than_the_retention_is_shown() {
         let (addr, lone, _dir) = served("http://127.0.0.1:1", open()).await;
-        let now = Utc::now();
-        let old = now - TimeDelta::hours(30);
-        let hour = old.duration_trunc(TimeDelta::hours(1)).unwrap();
+        let now = Timestamp::now();
+        let old = now - SignedDuration::from_hours(30);
+        let hour = data_avalanche_state::hour_of(old);
         let mut p = chunk(ChartScope::Pipeline("orders".into()), hour, "e1");
         p.series.insert("lag_seconds".into(), pts(&[(0, 1.0)]));
         written(&lone.node.charts, vec![p]).await;
-        let since = (now - TimeDelta::hours(31)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
+        let since = (now - SignedDuration::from_hours(31))
+            .strftime("%Y-%m-%dT%H:%M:%SZ")
+            .to_string();
         let (code, v) = json_of(
             addr,
             "GET",
@@ -935,12 +941,13 @@ mod tests {
         .await;
         assert_eq!(code, 200, "{v}");
         assert_eq!(v["series"][0]["points"], json!([]));
-        let kept = DateTime::parse_from_rfc3339(v["kept_since"].as_str().unwrap()).unwrap();
-        let expected = now - TimeDelta::hours(24);
-        assert!(
-            (kept.with_timezone(&Utc) - expected).num_seconds().abs() < 5,
-            "{v}"
-        );
+        let kept = v["kept_since"]
+            .as_str()
+            .unwrap()
+            .parse::<Timestamp>()
+            .unwrap();
+        let expected = now - SignedDuration::from_hours(24);
+        assert!((kept - expected).as_secs().abs() < 5, "{v}");
     }
 
     /// Every range query a fake Prometheus was asked: its form, and its `Authorization`.
@@ -1040,17 +1047,19 @@ mod tests {
 
     /// A lag sample 30 s ago, in the history kept.
     async fn recent(charts: &Charts) -> i64 {
-        let t = Utc::now() - TimeDelta::seconds(30);
-        let hour = t.duration_trunc(TimeDelta::hours(1)).unwrap();
+        let t = Timestamp::now() - SignedDuration::from_secs(30);
+        let hour = data_avalanche_state::hour_of(t);
         let mut p = chunk(ChartScope::Pipeline("orders".into()), hour, "e1");
-        let offset = u16::try_from((t - hour).num_seconds()).unwrap();
+        let offset = u16::try_from((t - hour).as_secs()).unwrap();
         p.series.insert("lag_seconds".into(), pts(&[(offset, 2.0)]));
         written(charts, vec![p]).await;
-        t.timestamp()
+        t.as_second()
     }
 
     fn since(hours: i64) -> String {
-        (Utc::now() - TimeDelta::hours(hours)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
+        (Timestamp::now() - SignedDuration::from_hours(hours))
+            .strftime("%Y-%m-%dT%H:%M:%SZ")
+            .to_string()
     }
 
     #[tokio::test]
@@ -1068,9 +1077,12 @@ mod tests {
         let step = v["step"].as_i64().unwrap();
         assert_eq!(step, 75, "30 h at 1440 points, a multiple of 15 s");
         let timestamp = |name: &str| {
-            DateTime::parse_from_rfc3339(v[name].as_str().unwrap())
+            v[name]
+                .as_str()
+                .unwrap()
+                .parse::<Timestamp>()
                 .unwrap()
-                .timestamp()
+                .as_second()
         };
         // The step `since` falls in, and the last step that ends by `kept_since`.
         let first = timestamp("since").div_euclid(step) * step;
@@ -1112,7 +1124,7 @@ mod tests {
     #[tokio::test]
     async fn a_pipeline_younger_than_the_retention_has_nothing_older() {
         // Created an hour after `kept_since`.
-        let born = (Utc::now() - TimeDelta::hours(23)).timestamp();
+        let born = (Timestamp::now() - SignedDuration::from_hours(23)).as_second();
         let (url, _) = fake_prometheus(200, Has::After(born)).await;
         let (addr, lone, _dir) = served_prometheus(&url).await;
         recent(&lone.node.charts).await;
diff --git a/crates/data-avalanche-api/src/lib.rs b/crates/data-avalanche-api/src/lib.rs
index a224708..c5dfa70 100644
--- a/crates/data-avalanche-api/src/lib.rs
+++ b/crates/data-avalanche-api/src/lib.rs
@@ -1175,7 +1175,7 @@ mod tests {
                 access: idp.token(serde_json::json!(["viewer"])),
                 refresh: None,
             },
-            chrono::Utc::now().timestamp() - 60,
+            jiff::Timestamp::now().as_second() - 60,
         );
         let cookie = session_cookie(&session);
         let sent = [
diff --git a/crates/data-avalanche-api/src/live.rs b/crates/data-avalanche-api/src/live.rs
index 905610c..e243b23 100644
--- a/crates/data-avalanche-api/src/live.rs
+++ b/crates/data-avalanche-api/src/live.rs
@@ -8,12 +8,12 @@ use axum::body::Bytes;
 use axum::extract::{Path, State};
 use axum::http::{HeaderMap, Method, StatusCode};
 use axum::response::Response;
-use chrono::{DateTime, Utc};
 use data_avalanche_cluster::{Actual, ControllerStatus};
 use data_avalanche_config::Pipeline;
 use data_avalanche_core::{HaltReason, TableRef};
 use data_avalanche_pipeline::{Phase, SnapshotProgress, TableFigures, WorkerStatus};
 use data_avalanche_state::{HaltsDoc, PipelineDocs, TableHalt};
+use jiff::{SignedDuration, Timestamp};
 use serde_json::{Value, json};
 
 use crate::peers::{Asked, DETAIL_LIMIT, FORWARDED_BY};
@@ -73,12 +73,12 @@ struct Row<'a> {
     snapshot: Option<&'a SnapshotProgress>,
     figures: Option<&'a TableFigures>,
     soft_dropped: usize,
-    fresh_as_of: Option<DateTime<Utc>>,
+    fresh_as_of: Option<Timestamp>,
     stale: bool,
 }
 
 impl Row<'_> {
-    fn json(&self, now: DateTime<Utc>) -> Value {
+    fn json(&self, now: Timestamp) -> Value {
         let figures = self.figures;
         json!({
             "table": self.table,
@@ -103,7 +103,7 @@ impl Row<'_> {
 
 /// A halt as a table's row shows it: why, where the sink's content of the table ends (`at`, when
 /// recorded), and since when (none for a halt recorded before 1.1.0).
-fn halt_json(reason: &HaltReason, at: Option<&TableHalt>, since: Option<DateTime<Utc>>) -> Value {
+fn halt_json(reason: &HaltReason, at: Option<&TableHalt>, since: Option<Timestamp>) -> Value {
     json!({
         "code": reason.code(),
         "detail": reason.to_string(),
@@ -114,7 +114,7 @@ fn halt_json(reason: &HaltReason, at: Option<&TableHalt>, since: Option<DateTime
 
 /// A pipeline's tables when no worker shows them: its recorded halts (a job's copy's left out),
 /// each as fresh as its halt began, none stale.
-pub(crate) fn stored(p: &Pipeline, halts: &HaltsDoc, now: DateTime<Utc>) -> Vec<Value> {
+pub(crate) fn stored(p: &Pipeline, halts: &HaltsDoc, now: Timestamp) -> Vec<Value> {
     halts
         .tables
         .iter()
@@ -145,11 +145,11 @@ fn tables(
     s: &ControllerStatus,
     w: &WorkerStatus,
     halts: Option<&HaltsDoc>,
-    now: DateTime<Utc>,
+    now: Timestamp,
 ) -> Vec<Value> {
     let replicating = replicating(s, w);
     let fresh = s.fresh_as_of(now);
-    let window = chrono::Duration::from_std(p.lag_target).unwrap_or(chrono::Duration::MAX);
+    let window = SignedDuration::try_from(p.lag_target).unwrap_or(SignedDuration::MAX);
     // A copy outside the config is listed while it copies: once it ends, or halts, its job
     // tells (its figures stay in `tables` until the worker ends).
     let all: BTreeSet<&TableRef> = w
@@ -201,7 +201,7 @@ pub(crate) fn answer(
     p: &Pipeline,
     s: &ControllerStatus,
     halts: Option<&HaltsDoc>,
-    now: DateTime<Utc>,
+    now: Timestamp,
 ) -> Value {
     let (actual, error) = s.actual.as_ref().map_or(("starting", None), actual_of);
     let w = s.worker.as_ref();
@@ -215,7 +215,7 @@ pub(crate) fn answer(
             },
             "read": w.read.as_ref().map(ToString::to_string),
             "checkpoint": w.checkpoint.as_ref().map(ToString::to_string),
-            "lag_seconds": fresh.map(|f| (now - f).as_seconds_f64()),
+            "lag_seconds": fresh.map(|f| (now - f).as_secs_f64()),
             "fresh_as_of": fresh,
             "degraded": w.degraded,
             "reconnects": w.reconnects,
@@ -275,7 +275,7 @@ async fn here(node: &Node, p: &Pipeline, docs: &PipelineDocs) -> Option<Result<V
             None
         }
     };
-    Some(Ok(answer(&me, p, &s, halts.as_ref(), Utc::now())))
+    Some(Ok(answer(&me, p, &s, halts.as_ref(), Timestamp::now())))
 }
 
 /// The lease holder's answer to the caller's request, sent on: `409` when no node holds the
@@ -408,11 +408,11 @@ mod tests {
 
     /// A worker that streams `orders`, committed 5 changes to it, has `items` halted and copies
     /// `audit`; its oldest change waiting is `lag` old.
-    fn worker(lag: chrono::Duration) -> WorkerStatus {
-        let now = Utc::now();
+    fn worker(lag: SignedDuration) -> WorkerStatus {
+        let now = Timestamp::now();
         let mut w = WorkerStatus {
             phase: Phase::Streaming,
-            unsynced_since_micros: Some((now - lag).timestamp_micros()),
+            unsynced_since_micros: Some((now - lag).as_microsecond()),
             tracked: [t("orders"), t("items")].into(),
             copied: [t("dumped")].into(),
             halted: [(t("items"), HaltReason::TableDropped)].into(),
@@ -499,7 +499,7 @@ mod tests {
     /// `copied`, and a copy that ended isn't listed.
     #[tokio::test]
     async fn the_node_that_runs_the_worker_answers_from_its_memory() {
-        let lagging = statuses(Actual::Running, Some(worker(chrono::Duration::seconds(90))));
+        let lagging = statuses(Actual::Running, Some(worker(SignedDuration::from_secs(90))));
         let (addr, lone, _dir) =
             served_with("http://127.0.0.1:1", open(), |n| n.statuses = lagging).await;
         let p = crate::test_support::config().pipelines["orders"].clone();
@@ -588,7 +588,7 @@ mod tests {
             tables: vec![halt],
             since: vec![],
         };
-        let now = Utc::now();
+        let now = Timestamp::now();
         let status = ControllerStatus {
             actual: Some(Actual::Running),
             ..ControllerStatus::default()
@@ -601,7 +601,7 @@ mod tests {
         let live = tables(
             &p,
             &status,
-            &worker(chrono::Duration::zero()),
+            &worker(SignedDuration::ZERO),
             Some(&halts),
             now,
         );
@@ -619,7 +619,7 @@ mod tests {
     /// and not at the default 60 s.
     #[test]
     fn a_table_is_stale_against_its_pipelines_lag_target() {
-        let behind = worker(chrono::Duration::seconds(45));
+        let behind = worker(SignedDuration::from_secs(45));
         let status = ControllerStatus {
             actual: Some(Actual::Running),
             pending_since_micros: behind.pending_since_micros(),
@@ -630,7 +630,7 @@ mod tests {
         let stale = |target: Duration| {
             let mut p = crate::test_support::config().pipelines["orders"].clone();
             p.lag_target = target;
-            let rows = tables(&p, &status, &behind, None, Utc::now());
+            let rows = tables(&p, &status, &behind, None, Timestamp::now());
             let orders = rows.iter().find(|r| r["table"] == "public.orders").unwrap();
             orders["stale"].clone()
         };
@@ -641,7 +641,7 @@ mod tests {
     /// A paused pipeline is behind by design: nothing is stale.
     #[tokio::test]
     async fn nothing_is_stale_while_paused() {
-        let mut w = worker(chrono::Duration::seconds(300));
+        let mut w = worker(SignedDuration::from_secs(300));
         w.phase = Phase::Paused;
         let paused = statuses(Actual::Paused, Some(w));
         let (addr, _lone, _dir) =
@@ -656,9 +656,9 @@ mod tests {
     /// replicating: reconnecting, retrying or in error.
     #[tokio::test]
     async fn through_an_outage_a_table_goes_stale() {
-        let caught_up = Utc::now() - chrono::Duration::seconds(90);
+        let caught_up = Timestamp::now() - SignedDuration::from_secs(90);
         let outage = || {
-            let mut w = worker(chrono::Duration::zero());
+            let mut w = worker(SignedDuration::ZERO);
             w.phase = Phase::Reconnecting {
                 error: "refused".into(),
             };
@@ -715,8 +715,8 @@ mod tests {
     /// the term's caught-up time still says what readers see, stale past the target.
     #[tokio::test]
     async fn a_retry_s_new_worker_keeps_the_term_s_freshness() {
-        let caught_up = Utc::now() - chrono::Duration::seconds(90);
-        let mut fresh = worker(chrono::Duration::zero());
+        let caught_up = Timestamp::now() - SignedDuration::from_secs(90);
+        let mut fresh = worker(SignedDuration::ZERO);
         fresh.phase = Phase::Starting;
         fresh.unsynced_since_micros = None;
         assert_eq!(fresh.caught_up_at, None);
@@ -804,7 +804,7 @@ mod tests {
             incarnation: 1_731_600_000_000,
         };
         lone.leases
-            .acquire("orders", &holder, Duration::from_secs(30), Utc::now())
+            .acquire("orders", &holder, Duration::from_secs(30), Timestamp::now())
             .await
             .unwrap();
     }
diff --git a/crates/data-avalanche-api/src/nodes.rs b/crates/data-avalanche-api/src/nodes.rs
index ec6b5cf..d2f2a63 100644
--- a/crates/data-avalanche-api/src/nodes.rs
+++ b/crates/data-avalanche-api/src/nodes.rs
@@ -7,9 +7,9 @@ use axum::body::Bytes;
 use axum::extract::{Path, RawQuery, State};
 use axum::http::{HeaderMap, Method, StatusCode};
 use axum::response::Response;
-use chrono::{DateTime, Utc};
 use data_avalanche_cluster::{GossipFigures, Members, Phase, Ring};
 use data_avalanche_telemetry::ProcessFigures;
+use jiff::Timestamp;
 use serde_json::{Value, json};
 
 use crate::peers::{ACTION_LIMIT, Asked, DETAIL_LIMIT, FORWARDED_BY, MAX_ANSWER, STATUS_LIMIT};
@@ -43,7 +43,7 @@ pub(crate) fn process_json(p: &ProcessFigures) -> Value {
 
 /// What the gossip saw of the node's peers and its probes, as of `now`: a suspicion a day old
 /// goes though no newer one came to prune it.
-pub(crate) fn gossip_json(members: &Members, mut g: GossipFigures, now: DateTime<Utc>) -> Value {
+pub(crate) fn gossip_json(members: &Members, mut g: GossipFigures, now: Timestamp) -> Value {
     g.forget_before(now);
     let (raised_more, received_more) = (g.raised_more(), g.received_more());
     let peers: Vec<Value> = members
@@ -139,7 +139,7 @@ async fn detail(node: &Node) -> Value {
     let started = me.and_then(|m| {
         i64::try_from(m.incarnation)
             .ok()
-            .and_then(DateTime::<Utc>::from_timestamp_millis)
+            .and_then(|ms| Timestamp::from_millisecond(ms).ok())
     });
     json!({
         "node": members.me,
@@ -160,7 +160,7 @@ async fn detail(node: &Node) -> Value {
         },
         "restart_pending": node.coordinator.restart_pending().await,
         "process": process_json(&p),
-        "gossip": gossip_json(&members, g, Utc::now()),
+        "gossip": gossip_json(&members, g, Timestamp::now()),
         "pipelines": held,
     })
 }
@@ -458,6 +458,7 @@ mod tests {
         served,
     };
     use crate::{Auth, Stop};
+    use jiff::SignedDuration;
 
     fn json(text: &str) -> Value {
         serde_json::from_str(text).unwrap_or_else(|e| panic!("{e}: {text}"))
@@ -628,7 +629,12 @@ mod tests {
         for id in want.iter().chain([&"p05".to_owned()]) {
             let by = if id == "p05" { "node-b" } else { "node-a" };
             lone.leases
-                .acquire(id, &holder(by), Duration::from_secs(30), chrono::Utc::now())
+                .acquire(
+                    id,
+                    &holder(by),
+                    Duration::from_secs(30),
+                    jiff::Timestamp::now(),
+                )
                 .await
                 .unwrap();
         }
@@ -674,8 +680,8 @@ mod tests {
     async fn the_detail_shows_only_a_day_s_suspicions() {
         let (b, _log) = fake(Duration::ZERO).await;
         let (_, lone, _dir) = served(&b, open()).await;
-        let now = chrono::Utc::now();
-        let old = now - chrono::Duration::hours(25);
+        let now = jiff::Timestamp::now();
+        let old = now - SignedDuration::from_hours(25);
         let mut figures = data_avalanche_cluster::GossipFigures::default();
         figures.raised = vec![("node-b".into(), old), ("node-b".into(), now)];
         figures.received = vec![old];
diff --git a/crates/data-avalanche-api/src/oauth2.rs b/crates/data-avalanche-api/src/oauth2.rs
index f548416..706597d 100644
--- a/crates/data-avalanche-api/src/oauth2.rs
+++ b/crates/data-avalanche-api/src/oauth2.rs
@@ -17,8 +17,8 @@ use axum::http::{HeaderMap, Method, StatusCode, header};
 use axum::response::{IntoResponse, Response};
 use base64::Engine;
 use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
-use chrono::Utc;
 use data_avalanche_config::{ApiAuth, ApiOauth2};
+use jiff::Timestamp;
 use serde::{Deserialize, Serialize};
 use serde_json::{Value, json};
 
@@ -658,7 +658,7 @@ pub(crate) async fn start(State(api): State<Api>, RawQuery(raw): RawQuery) -> Re
         state: random_token(),
         verifier: random_token(),
         next,
-        at: Utc::now().timestamp(),
+        at: Timestamp::now().as_second(),
     };
     let mut to = match url::Url::parse(&endpoints.authorization) {
         Ok(u) => u,
@@ -721,7 +721,7 @@ pub(crate) async fn callback(
         .and_then(|v| c.sessions.sealer.open("oauth2", v).ok())
         .and_then(|plain| serde_json::from_slice(&plain).ok())
         .filter(|s: &Started| {
-            Utc::now().timestamp() - s.at
+            Timestamp::now().as_second() - s.at
                 < i64::try_from(SIGN_IN_WITHIN.as_secs()).unwrap_or(i64::MAX)
         });
     let Some(started) = started else {
@@ -805,7 +805,7 @@ pub(crate) async fn callback(
             access: tokens.access,
             refresh: tokens.refresh,
         },
-        Utc::now().timestamp(),
+        Timestamp::now().as_second(),
     );
     let cookies = match session_cookies(&session, c.sessions) {
         Ok(cookies) => cookies,
@@ -882,11 +882,11 @@ pub(crate) async fn due(
     else {
         return None;
     };
-    let now = Utc::now();
+    let now = Timestamp::now();
     if now >= c.sessions.ends(session.signed_in) {
         return None;
     }
-    let left = expires_in(access, now.timestamp())?;
+    let left = expires_in(access, now.as_second())?;
     if left > i64::try_from(REFRESH_AHEAD.as_secs()).unwrap_or(i64::MAX) {
         return None;
     }
@@ -926,10 +926,10 @@ pub(crate) async fn refresh(
         return over("the cluster's sign-in changed since the session began".into());
     }
     let ends = c.sessions.ends(session.signed_in);
-    if Utc::now() >= ends {
+    if Timestamp::now() >= ends {
         return over(format!(
             "the session expired at {} ({} after sign-in)",
-            ends.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
+            ends.strftime("%Y-%m-%dT%H:%M:%SZ"),
             crate::auth::span(c.sessions.ttl)
         ));
     }
@@ -1321,13 +1321,13 @@ mod tests {
         let idp = Issuer::start().await;
         let addr = node(&idp, |_| {}).await;
         let mut claims = idp.claims(json!(["operator"]));
-        claims["exp"] = json!(Utc::now().timestamp() + 30);
+        claims["exp"] = json!(Timestamp::now().as_second() + 30);
         let old = Session::new(
             By::Oauth2 {
                 access: idp.sign("k1", &claims),
                 refresh: Some("refresh-0".into()),
             },
-            Utc::now().timestamp() - 600,
+            Timestamp::now().as_second() - 600,
         );
         let cookie = crate::test_support::session_cookie(&old);
         let page = |cookie: String| async move {
@@ -1354,13 +1354,13 @@ mod tests {
         idp.sign_ins.refusing.store(true, Ordering::SeqCst);
         let addr = node(&idp, |_| {}).await;
         let mut claims = idp.claims(json!(["operator"]));
-        claims["exp"] = json!(Utc::now().timestamp() - 120);
+        claims["exp"] = json!(Timestamp::now().as_second() - 120);
         let old = Session::new(
             By::Oauth2 {
                 access: idp.sign("k1", &claims),
                 refresh: Some("refresh-0".into()),
             },
-            Utc::now().timestamp() - 600,
+            Timestamp::now().as_second() - 600,
         );
         let cookie = crate::test_support::session_cookie(&old);
         let (code, _, page) =
@@ -1372,7 +1372,7 @@ mod tests {
             "{page}"
         );
         // The app's refresh too: a refusal (`invalid_grant`) is a 401, the cookies kept.
-        let now = Utc::now().timestamp();
+        let now = Timestamp::now().as_second();
         let session = oauth2_session(&idp, "refresh-app", now - 600, now + 30);
         let (code, head, text) = refresh_of(addr, &session).await;
         assert_eq!(code, 401, "{text}");
@@ -1390,7 +1390,7 @@ mod tests {
         *idp.sign_ins.discovery.lock().unwrap() =
             json!({ "token_endpoint": "http://127.0.0.1:1/token" });
         let addr = node(&idp, |_| {}).await;
-        let now = Utc::now().timestamp();
+        let now = Timestamp::now().as_second();
         let expired = oauth2_session(&idp, "refresh-page", now - 600, now - 120);
         let cookie = crate::test_support::session_cookie(&expired);
         let (code, head, page) =
@@ -1428,7 +1428,7 @@ mod tests {
         let idp = Issuer::start().await;
         idp.sign_ins.failing.store(503, Ordering::SeqCst);
         let addr = node(&idp, |_| {}).await;
-        let now = Utc::now().timestamp();
+        let now = Timestamp::now().as_second();
         let session = oauth2_session(&idp, "refresh-0", now - 600, now + 30);
         let (code, head, text) = refresh_of(addr, &session).await;
         assert_eq!(code, 503, "{text}");
@@ -1448,7 +1448,7 @@ mod tests {
         let idp = Issuer::start().await;
         idp.sign_ins.failing.store(503, Ordering::SeqCst);
         let addr = node(&idp, |_| {}).await;
-        let now = Utc::now().timestamp();
+        let now = Timestamp::now().as_second();
         let session = oauth2_session(&idp, "refresh-0", now - 600, now + 30);
         let (a, b) = tokio::join!(refresh_of(addr, &session), refresh_of(addr, &session));
         assert_eq!((a.0, b.0), (503, 503), "{} {}", a.2, b.2);
@@ -1463,7 +1463,7 @@ mod tests {
             let idp = Issuer::start().await;
             idp.sign_ins.failing.store(status, Ordering::SeqCst);
             let addr = node(&idp, |_| {}).await;
-            let now = Utc::now().timestamp();
+            let now = Timestamp::now().as_second();
             let session = oauth2_session(&idp, "refresh-0", now - 600, now + 30);
             let (code, head, text) = refresh_of(addr, &session).await;
             assert_eq!(code, 503, "{status}: {text}");
@@ -1559,7 +1559,7 @@ mod tests {
                 access: idp.token(json!(["operator"])),
                 refresh: None,
             },
-            Utc::now().timestamp(),
+            Timestamp::now().as_second(),
         );
         let cookie = crate::test_support::session_cookie(&none);
         let with = [
@@ -1658,7 +1658,7 @@ mod tests {
     async fn an_ended_session_isn_t_refreshed() {
         let idp = Issuer::start().await;
         let addr = node(&idp, |_| {}).await;
-        let now = Utc::now().timestamp();
+        let now = Timestamp::now().as_second();
         let ended = oauth2_session(&idp, "refresh-0", now - 9 * 3600, now - 60);
         let (code, head, text) = refresh_of(addr, &ended).await;
         assert_eq!(code, 401, "{text}");
@@ -1691,7 +1691,7 @@ mod tests {
         assert!(page.contains("can&#39;t be checked now"), "{page}");
         assert!(!page.contains("data-seconds"), "{page}");
         let addr = node(&idp, |_| {}).await;
-        let now = Utc::now().timestamp();
+        let now = Timestamp::now().as_second();
         let session = oauth2_session(&idp, "refresh-0", now, now + 30);
         let (code, _, text) = refresh_of(addr, &session).await;
         assert_eq!(code, 503, "{text}");
@@ -1710,7 +1710,7 @@ mod tests {
         let roles: Vec<String> = (0..2000).map(|i| format!("role-{i:05}")).collect();
         *idp.sign_ins.roles.lock().unwrap() = json!(roles);
         let addr = node(&idp, |_| {}).await;
-        let now = Utc::now().timestamp();
+        let now = Timestamp::now().as_second();
         let old = oauth2_session(&idp, "refresh-page", now - 600, now + 30);
         let cookie = crate::test_support::session_cookie(&old);
         let (code, _, page) =
@@ -1772,7 +1772,7 @@ mod tests {
         let idp = Issuer::start().await;
         *idp.sign_ins.held.lock().unwrap() = Some("refresh-a".into());
         let addr = node(&idp, |_| {}).await;
-        let now = Utc::now().timestamp();
+        let now = Timestamp::now().as_second();
         let page = |session: Session| {
             let cookie = crate::test_support::session_cookie(&session);
             async move { request(addr, "GET", "/ui/", &[("Cookie", cookie.as_str())], "").await }
diff --git a/crates/data-avalanche-api/src/pipelines.rs b/crates/data-avalanche-api/src/pipelines.rs
index 248e523..00aa8b2 100644
--- a/crates/data-avalanche-api/src/pipelines.rs
+++ b/crates/data-avalanche-api/src/pipelines.rs
@@ -7,7 +7,6 @@ use axum::Extension;
 use axum::extract::{Path, State};
 use axum::http::StatusCode;
 use axum::response::Response;
-use chrono::Utc;
 use data_avalanche_cluster::Members;
 use data_avalanche_config::Pipeline;
 use data_avalanche_core::SourcePosition;
@@ -15,6 +14,7 @@ use data_avalanche_state::{
     Action, ActualState, DesiredState, LeaseDoc, PipelineDocs, Request, StateError, StatusDoc,
     Transition,
 };
+use jiff::Timestamp;
 use serde_json::{Value, json};
 
 use crate::{Api, Failure, Node, Principal, READ_AT_ONCE, body, starting};
@@ -374,7 +374,7 @@ async fn ask(api: &Api, id: &str, action: Action, by: &Principal) -> Response {
     }
     let request = Request {
         id: uuid::Uuid::new_v4().to_string(),
-        at: Utc::now(),
+        at: Timestamp::now(),
     };
     match docs.request(action, request.clone()).await {
         Ok(()) => {
@@ -441,7 +441,7 @@ mod tests {
         };
         match lone
             .leases
-            .acquire("orders", &holder, Duration::from_secs(30), Utc::now())
+            .acquire("orders", &holder, Duration::from_secs(30), Timestamp::now())
             .await
             .unwrap()
         {
@@ -458,7 +458,7 @@ mod tests {
             error: None,
             code: None,
             degraded: None,
-            written_at: Utc::now(),
+            written_at: Timestamp::now(),
         }
     }
 
@@ -567,7 +567,7 @@ mod tests {
             assert_eq!(v["actual_state"], "starting", "{node} at epoch {epoch}");
         }
 
-        lone.leases.release(&lease, Utc::now()).await.unwrap();
+        lone.leases.release(&lease, Timestamp::now()).await.unwrap();
         let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
         assert_eq!(v["actual_state"], "unowned");
         assert_eq!(v["holder"]["released"], true);
@@ -593,12 +593,12 @@ mod tests {
         };
         let lease = held_by_process(&lone, "node-b", 1).await;
         assert_eq!(stale().await, true, "a node that isn't a member");
-        lone.leases.release(&lease, Utc::now()).await.unwrap();
+        lone.leases.release(&lease, Timestamp::now()).await.unwrap();
         let v = json_of(addr, "GET", "/v1/pipelines").await.1;
         assert_eq!(v["pipelines"][0]["holder_stale"], Value::Null, "{v}");
         let lease = held_by_process(&lone, "node-a", 2).await;
         assert_eq!(stale().await, true, "another process of this node");
-        lone.leases.release(&lease, Utc::now()).await.unwrap();
+        lone.leases.release(&lease, Timestamp::now()).await.unwrap();
         held_by_process(&lone, "node-a", 1).await;
         assert_eq!(stale().await, false, "this node's own process");
     }
@@ -626,8 +626,8 @@ mod tests {
             holder_node_id: "node-b".into(),
             holder_incarnation: 7,
             owner_epoch: 1,
-            acquired_at: Utc::now(),
-            renewed_at: Utc::now(),
+            acquired_at: Timestamp::now(),
+            renewed_at: Timestamp::now(),
             lease_duration_ms: 15_000,
             released: false,
         };
@@ -647,7 +647,7 @@ mod tests {
         let (addr, lone, docs, _dir) = served().await;
         // `held_by` first gives epoch 1: release and take the lease again for epoch 2.
         let first = held_by(&lone, "node-b").await;
-        lone.leases.release(&first, Utc::now()).await.unwrap();
+        lone.leases.release(&first, Timestamp::now()).await.unwrap();
         held_by(&lone, "node-b").await;
         let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
         assert_eq!(v["holder"]["owner_epoch"], 2, "{v}");
diff --git a/crates/data-avalanche-api/src/prometheus.rs b/crates/data-avalanche-api/src/prometheus.rs
index 3f19f21..60428da 100644
--- a/crates/data-avalanche-api/src/prometheus.rs
+++ b/crates/data-avalanche-api/src/prometheus.rs
@@ -6,9 +6,9 @@
 use std::collections::BTreeMap;
 use std::sync::{Arc, Mutex};
 
-use chrono::{DateTime, Utc};
 use data_avalanche_config::{Prometheus, PrometheusAuth};
 use data_avalanche_state::Series;
+use jiff::Timestamp;
 use serde::Deserialize;
 
 /// The largest answer read from Prometheus.
@@ -167,8 +167,8 @@ impl PrometheusClient {
     pub async fn range(
         &self,
         query: &str,
-        start: DateTime<Utc>,
-        end: DateTime<Utc>,
+        start: Timestamp,
+        end: Timestamp,
         step: i64,
     ) -> Result<BTreeMap<String, Vec<(i64, f64)>>, PrometheusError> {
         let url = format!(
@@ -177,8 +177,8 @@ impl PrometheusClient {
         );
         let form = url::form_urlencoded::Serializer::new(String::new())
             .append_pair("query", query)
-            .append_pair("start", &start.timestamp().to_string())
-            .append_pair("end", &end.timestamp().to_string())
+            .append_pair("start", &start.as_second().to_string())
+            .append_pair("end", &end.as_second().to_string())
             .append_pair("step", &format!("{step}s"))
             .finish();
         let mut req = self
@@ -271,7 +271,7 @@ impl PrometheusClient {
 /// How the node's last read of Prometheus went.
 #[derive(Debug, Clone, PartialEq, Eq)]
 pub struct Outcome {
-    pub at: DateTime<Utc>,
+    pub at: Timestamp,
     /// The error; `None` when it answered.
     pub error: Option<String>,
 }
@@ -316,6 +316,8 @@ impl PrometheusReader {
 mod tests {
     use data_avalanche_state::{SeriesScope, series_of};
 
+    use jiff::SignedDuration;
+
     use super::*;
 
     fn s(name: &str) -> &'static Series {
@@ -364,7 +366,7 @@ mod tests {
         let r = PrometheusReader::default();
         let a = r.client(&config).unwrap();
         let failing = Outcome {
-            at: Utc::now(),
+            at: Timestamp::now(),
             error: Some("unreachable".into()),
         };
         r.record(failing.clone());
@@ -426,8 +428,8 @@ mod tests {
     async fn ask(
         c: &PrometheusClient,
     ) -> Result<BTreeMap<String, Vec<(i64, f64)>>, PrometheusError> {
-        let end = Utc::now();
-        c.range("up", end - chrono::TimeDelta::hours(1), end, 60)
+        let end = Timestamp::now();
+        c.range("up", end - SignedDuration::from_hours(1), end, 60)
             .await
     }
 
diff --git a/crates/data-avalanche-api/src/publish.rs b/crates/data-avalanche-api/src/publish.rs
index 6f4520b..486d5d0 100644
--- a/crates/data-avalanche-api/src/publish.rs
+++ b/crates/data-avalanche-api/src/publish.rs
@@ -12,8 +12,8 @@
 use std::collections::{BTreeMap, BTreeSet};
 use std::time::Duration;
 
-use chrono::{DateTime, Utc};
 use data_avalanche_cluster::{Actual, ControllerStatus, Live};
+use jiff::Timestamp;
 use serde_json::{Value, json};
 use tokio::time::MissedTickBehavior;
 
@@ -39,7 +39,7 @@ impl Publisher {
     /// when a stream opened on the node since), and a `standby` for each that stopped running
     /// here. Read from memory alone, without waiting on anything: a reload holding the config
     /// never holds them.
-    pub(crate) fn states(&mut self, node: &Node, now: DateTime<Utc>) -> Vec<Live> {
+    pub(crate) fn states(&mut self, node: &Node, now: Timestamp) -> Vec<Live> {
         let opened = node.feed.opened();
         if opened != self.opened {
             self.sent.clear();
@@ -87,7 +87,7 @@ fn running(node: &Node) -> BTreeMap<String, ControllerStatus> {
 
 /// At `now`, each pipeline the node runs's live figures, then the node's own. It reads the
 /// config the coordinator holds, which a reload may hold a while: the states are sent first.
-pub(crate) async fn figures(node: &Node, now: DateTime<Utc>) -> Vec<Live> {
+pub(crate) async fn figures(node: &Node, now: Timestamp) -> Vec<Live> {
     let me = node.members.borrow().me.clone();
     let config = node.coordinator.config().await;
     let running = running(node);
@@ -106,7 +106,7 @@ pub(crate) async fn figures(node: &Node, now: DateTime<Utc>) -> Vec<Live> {
 }
 
 /// A pipeline's state message.
-fn state_of(me: &str, id: &str, now: DateTime<Utc>, state: &Value) -> Live {
+fn state_of(me: &str, id: &str, now: Timestamp, state: &Value) -> Live {
     let mut data = json!({ "node": me, "pipeline": id, "at": now });
     for (k, v) in state.as_object().into_iter().flatten() {
         data[k] = v.clone();
@@ -119,7 +119,7 @@ fn state_of(me: &str, id: &str, now: DateTime<Utc>, state: &Value) -> Live {
 }
 
 /// The node's own figures: its phase, process and gossip, and the pipelines it runs.
-fn node_of(node: &Node, me: &str, running: BTreeSet<String>, now: DateTime<Utc>) -> Live {
+fn node_of(node: &Node, me: &str, running: BTreeSet<String>, now: Timestamp) -> Live {
     let members = node.members.borrow().clone();
     let process = *node.process.borrow();
     let gossip = node.gossip.borrow().clone();
@@ -150,7 +150,7 @@ pub async fn publish(node: Node) {
             publisher = Publisher::default();
             continue;
         }
-        let now = Utc::now();
+        let now = Timestamp::now();
         // The states first: the figures wait on the config, which a reload may hold.
         for live in publisher.states(&node, now) {
             node.feed.publish(live);
@@ -208,7 +208,7 @@ mod tests {
     async fn a_pipeline_s_state_is_sent_when_it_changes() {
         let (node, tx, _dir) = node(Actual::Running).await;
         let mut p = Publisher::default();
-        let now = Utc::now();
+        let now = Timestamp::now();
         let sent = p.states(&node, now);
         assert_eq!(kinds(&sent), ["pipeline"]);
         let d = &sent[0].data;
@@ -255,7 +255,7 @@ mod tests {
     async fn a_stream_that_opens_gets_every_state_again() {
         let (node, _tx, _dir) = node(Actual::Paused).await;
         let mut p = Publisher::default();
-        let now = Utc::now();
+        let now = Timestamp::now();
         let first = node.feed.subscribe();
         assert_eq!(p.states(&node, now).len(), 1);
         assert!(p.states(&node, now).is_empty());
@@ -273,7 +273,7 @@ mod tests {
     async fn a_stream_that_opens_as_another_closes_gets_every_state_again() {
         let (node, _tx, _dir) = node(Actual::Paused).await;
         let mut p = Publisher::default();
-        let now = Utc::now();
+        let now = Timestamp::now();
         let first = node.feed.subscribe();
         assert_eq!(p.states(&node, now).len(), 1);
         assert!(p.states(&node, now).is_empty());
@@ -288,7 +288,7 @@ mod tests {
     async fn figures_are_the_live_answer_and_the_node_s_own() {
         let (node, _tx, _dir) = node(Actual::Running).await;
         let mut p = Publisher::default();
-        let now = Utc::now();
+        let now = Timestamp::now();
         assert_eq!(kinds(&p.states(&node, now)), ["pipeline"]);
         let sent = figures(&node, now).await;
         assert_eq!(kinds(&sent), ["figures", "node"]);
diff --git a/crates/data-avalanche-api/src/snapshots.rs b/crates/data-avalanche-api/src/snapshots.rs
index 8916091..baf6bf8 100644
--- a/crates/data-avalanche-api/src/snapshots.rs
+++ b/crates/data-avalanche-api/src/snapshots.rs
@@ -11,13 +11,13 @@ use axum::Extension;
 use axum::extract::{Path, RawQuery, State};
 use axum::http::StatusCode;
 use axum::response::Response;
-use chrono::{DateTime, Utc};
 use data_avalanche_config::{Pipeline, SourceType, key_table};
 use data_avalanche_core::TableRef;
 use data_avalanche_state::{
     Action, DesiredState, JobCancel, JobStatus, JobTable, JobTableStatus, PipelineDocs, Request,
     SnapshotJobDoc, StateError,
 };
+use jiff::{SignedDuration, Timestamp};
 use serde::Deserialize;
 use serde_json::{Value, json};
 
@@ -137,12 +137,12 @@ pub(crate) fn lake(truncate: bool, t: &JobTable) -> &'static str {
 }
 
 /// The least a job runs before its rate is shown: a shorter run's rate says little.
-const RATE_AFTER: chrono::TimeDelta = chrono::TimeDelta::seconds(60);
+const RATE_AFTER: SignedDuration = SignedDuration::from_secs(60);
 
 /// A running job's copy rate, rows a second, since its first table began, and the seconds left
 /// at that rate from the source's estimates of its unended tables. No rate before
 /// [`RATE_AFTER`], once it ended or is cancelled; no ETA without a rate or an estimate of every unended table.
-fn pace(j: &SnapshotJobDoc, now: DateTime<Utc>) -> (Option<u64>, Option<u64>) {
+fn pace(j: &SnapshotJobDoc, now: Timestamp) -> (Option<u64>, Option<u64>) {
     if j.is_finished() || j.cancel.is_some() {
         return (None, None);
     }
@@ -154,10 +154,7 @@ fn pace(j: &SnapshotJobDoc, now: DateTime<Utc>) -> (Option<u64>, Option<u64>) {
         return (None, None);
     }
     let done: u64 = j.tables.iter().map(|t| t.rows_done).sum();
-    let rate = done * 1000
-        / u64::try_from(ran.num_milliseconds())
-            .unwrap_or(u64::MAX)
-            .max(1);
+    let rate = done * 1000 / u64::try_from(ran.as_millis()).unwrap_or(u64::MAX).max(1);
     if rate == 0 {
         return (Some(0), None);
     }
@@ -180,7 +177,7 @@ pub(crate) fn table_status(s: JobTableStatus) -> &'static str {
     }
 }
 
-fn job_json(p: &Pipeline, j: &SnapshotJobDoc, now: DateTime<Utc>) -> Value {
+fn job_json(p: &Pipeline, j: &SnapshotJobDoc, now: Timestamp) -> Value {
     let (rate, eta) = pace(j, now);
     json!({
         "job_id": j.job_id,
@@ -319,7 +316,7 @@ async fn start_job(
             ));
         }
     }
-    let mut job = SnapshotJobDoc::new(new_job_id(&p.id), tables, by.name.clone(), Utc::now());
+    let mut job = SnapshotJobDoc::new(new_job_id(&p.id), tables, by.name.clone(), Timestamp::now());
     job.truncate = truncate;
     job.note = note;
     job.requested_role = Some(by.role.to_string());
@@ -341,7 +338,7 @@ async fn start_job(
         );
     }
     tracing::info!(pipeline = %p.name, by = %by.name, job = %job.job_id, tables = job.tables.len(), truncate, retry_of = ?job.retry_of, "snapshot job asked through the API");
-    let v = job_json(p, &job, Utc::now());
+    let v = job_json(p, &job, Timestamp::now());
     let mut answer = json!({
         "job_id": v["job_id"],
         "status": v["status"],
@@ -445,7 +442,7 @@ pub(crate) async fn cancel(
     let cancel = JobCancel {
         by: by.name.clone(),
         role: by.role.to_string(),
-        at: Utc::now(),
+        at: Timestamp::now(),
         note,
     };
     let updated = docs
@@ -608,7 +605,7 @@ pub(crate) async fn list(State(api): State<Api>, Path(id): Path<String>) -> Resp
         Ok(found) => found,
         Err(f) => return f.into(),
     };
-    let now = Utc::now();
+    let now = Timestamp::now();
     match docs.snapshot_jobs().await {
         Ok(jobs) => body(
             StatusCode::OK,
@@ -624,7 +621,7 @@ pub(crate) async fn get(State(api): State<Api>, Path(job_id): Path<String>) -> R
         return starting();
     };
     match job_of(node, &job_id).await {
-        Ok((p, _, job)) => body(StatusCode::OK, &job_json(&p, &job, Utc::now())),
+        Ok((p, _, job)) => body(StatusCode::OK, &job_json(&p, &job, Timestamp::now())),
         Err(f) => f.into(),
     }
 }
@@ -790,7 +787,7 @@ pub(crate) async fn all(State(api): State<Api>, RawQuery(raw): RawQuery) -> Resp
         .buffered(READ_AT_ONCE)
         .collect::<Vec<_>>()
         .await;
-    let now = Utc::now();
+    let now = Timestamp::now();
     let mut jobs = vec![];
     let mut unreadable = vec![];
     for (p, got) in pipelines.into_iter().zip(read) {
@@ -818,13 +815,13 @@ mod tests {
     use std::net::SocketAddr;
     use std::time::Duration;
 
-    use chrono::Utc;
     use data_avalanche_core::TableRef;
     use data_avalanche_state::{
         Acquired, DesiredState, Holder, JobCancel, JobStatus, JobTable, JobTableStatus,
         PipelineDocs, SnapshotJobDoc,
     };
     use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
+    use jiff::{SignedDuration, Timestamp};
     use serde_json::{Value, json};
     use tempfile::TempDir;
 
@@ -850,7 +847,7 @@ mod tests {
         };
         let got = lone
             .leases
-            .acquire("orders", &holder, Duration::from_secs(30), Utc::now())
+            .acquire("orders", &holder, Duration::from_secs(30), Timestamp::now())
             .await
             .unwrap();
         assert!(matches!(got, Acquired::Mine(_)));
@@ -981,7 +978,7 @@ mod tests {
         // DA-SNAP-21: a job whose restart was lost gets it again when its table is asked.
         let other = data_avalanche_state::Request {
             id: "someone-else".into(),
-            at: Utc::now(),
+            at: Timestamp::now(),
         };
         docs.request(data_avalanche_state::Action::Restart, other)
             .await
@@ -991,7 +988,7 @@ mod tests {
         assert_eq!(docs.requests().await.unwrap().restart.unwrap().id, first);
         docs.update_snapshot_job(&first, |j| {
             j.tables[0].status = JobTableStatus::Running;
-            j.settle(Utc::now());
+            j.settle(Timestamp::now());
         })
         .await
         .unwrap();
@@ -1003,7 +1000,7 @@ mod tests {
         );
         docs.update_snapshot_job(&first, |j| {
             j.tables[0].status = JobTableStatus::Completed;
-            j.settle(Utc::now());
+            j.settle(Timestamp::now());
         })
         .await
         .unwrap();
@@ -1061,11 +1058,11 @@ mod tests {
             "orders~0190".into(),
             vec![TableRef::new("public", "orders")],
             "ops".into(),
-            Utc::now(),
+            Timestamp::now(),
         );
         job.tables[0].status = JobTableStatus::Failed;
         job.tables[0].error = Some("no such table".into());
-        job.settle(Utc::now());
+        job.settle(Timestamp::now());
         docs.create_snapshot_job(&job).await.unwrap();
         let (code, v) = json_of(addr, "GET", "/v1/snapshots/orders~0190").await;
         assert_eq!(code, 200, "{v}");
@@ -1114,12 +1111,12 @@ mod tests {
                 .map(|(n, _)| TableRef::new("public", *n))
                 .collect(),
             "ops".into(),
-            Utc::now(),
+            Timestamp::now(),
         );
         for (t, (_, s)) in job.tables.iter_mut().zip(tables) {
             t.status = *s;
         }
-        job.settle(Utc::now());
+        job.settle(Timestamp::now());
         docs.create_snapshot_job(&job).await.unwrap();
     }
 
@@ -1162,8 +1159,8 @@ mod tests {
         assert_eq!(v["unchanged"], true);
 
         docs.update_snapshot_job("orders~01", |j| {
-            j.tables[0].end(JobTableStatus::Cancelled, None, Utc::now());
-            j.settle(Utc::now());
+            j.tables[0].end(JobTableStatus::Cancelled, None, Timestamp::now());
+            j.settle(Timestamp::now());
         })
         .await
         .unwrap();
@@ -1253,8 +1250,8 @@ mod tests {
         .await;
         assert_eq!(code, 409, "{v}");
         docs.update_snapshot_job(&id, |j| {
-            j.tables[0].end(JobTableStatus::Completed, None, Utc::now());
-            j.settle(Utc::now());
+            j.tables[0].end(JobTableStatus::Completed, None, Timestamp::now());
+            j.settle(Timestamp::now());
         })
         .await
         .unwrap();
@@ -1294,7 +1291,7 @@ mod tests {
         let mut t = JobTable::queued(TableRef::new("public", "a"));
         t.status = status;
         t.rows_done = rows_done;
-        t.started_at = started.then(Utc::now);
+        t.started_at = started.then(Timestamp::now);
         t
     }
 
@@ -1327,7 +1324,7 @@ mod tests {
 
     #[test]
     fn a_job_s_pace_is_its_rate_and_the_time_its_estimates_leave() {
-        let t0 = Utc::now();
+        let t0 = Timestamp::now();
         let mut job = SnapshotJobDoc::new(
             "orders~01".into(),
             vec![
@@ -1349,7 +1346,7 @@ mod tests {
             t.started_at = Some(t0);
         }
         job.settle(t0);
-        let at = |s: i64| t0 + chrono::TimeDelta::seconds(s);
+        let at = |s: i64| t0 + SignedDuration::from_secs(s);
         assert_eq!(super::pace(&job, at(59)), (None, None), "under a minute");
         // 1000 rows in 100 s; (1000 - 400) + 500 left.
         assert_eq!(super::pace(&job, at(100)), (Some(10), Some(110)));
@@ -1473,7 +1470,7 @@ mod tests {
                 j.cancel = Some(JobCancel {
                     by: "ops".into(),
                     role: "operator".into(),
-                    at: Utc::now(),
+                    at: Timestamp::now(),
                     note: None,
                 });
             })
@@ -1546,10 +1543,10 @@ mod tests {
             "orders~01".into(),
             vec![TableRef::new("public", "a")],
             "ops".into(),
-            Utc::now(),
+            Timestamp::now(),
         );
         job.tables[0].status = JobTableStatus::Completed;
-        job.settle(Utc::now());
+        job.settle(Timestamp::now());
         let listed = [("orders~01".to_owned(), job)];
         ended.keep("orders", &listed);
         ended.keep("gone", &listed);
@@ -1594,7 +1591,7 @@ mod tests {
     /// A cancelled job shows no rate and no ETA: its copies are stopping.
     #[test]
     fn a_cancelling_job_shows_no_pace() {
-        let t0 = Utc::now();
+        let t0 = Timestamp::now();
         let mut job = SnapshotJobDoc::new(
             "orders~01".into(),
             vec![TableRef::new("public", "a")],
@@ -1605,7 +1602,7 @@ mod tests {
         job.tables[0].rows_done = 1000;
         job.tables[0].estimate = Some(2000);
         job.tables[0].started_at = Some(t0);
-        let later = t0 + chrono::TimeDelta::seconds(100);
+        let later = t0 + SignedDuration::from_secs(100);
         assert_eq!(super::pace(&job, later), (Some(10), Some(100)));
         job.cancel = Some(JobCancel {
             by: "ops".into(),
@@ -1776,7 +1773,7 @@ mod tests {
         let theirs = JobCancel {
             by: "first".into(),
             role: "operator".into(),
-            at: Utc::now(),
+            at: Timestamp::now(),
             note: Some("theirs".into()),
         };
         *store.rival.lock().unwrap() = Some(("orders~01".into(), json!({ "cancel": theirs })));
diff --git a/crates/data-avalanche-api/src/stream.rs b/crates/data-avalanche-api/src/stream.rs
index ae8caa4..e849661 100644
--- a/crates/data-avalanche-api/src/stream.rs
+++ b/crates/data-avalanche-api/src/stream.rs
@@ -22,9 +22,9 @@ use axum::extract::{RawQuery, State};
 use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
 use axum::response::sse::{Event, KeepAlive, Sse};
 use axum::response::{IntoResponse, Response};
-use chrono::{DateTime, Utc};
 use data_avalanche_cluster::{Live, MAX_STREAMS, Members, Opened};
 use data_avalanche_config::{ResolvedConfig, Role};
+use jiff::Timestamp;
 use serde_json::{Value, json};
 use tokio::sync::{Notify, broadcast, mpsc, watch};
 use tokio::task::{AbortHandle, JoinSet};
@@ -253,7 +253,7 @@ async fn deliver(tx: &mpsc::Sender<Event>, opened: &mut Opened, e: Event) -> boo
 struct Recheck {
     auth: Arc<Auth>,
     presented: Presented,
-    expires: Option<DateTime<Utc>>,
+    expires: Option<Timestamp>,
 }
 
 /// What a stream follows its peers with: the node's members and client, the stream's own path
@@ -282,7 +282,7 @@ impl Recheck {
     fn next_check(&self) -> Instant {
         let every = Instant::now() + CREDENTIALS_EVERY;
         self.expires
-            .and_then(|at| (at - Utc::now()).to_std().ok())
+            .and_then(|at| Duration::try_from(at - Timestamp::now()).ok())
             .map_or(every, |left| {
                 every.min(Instant::now() + left + Duration::from_secs(1))
             })
@@ -440,7 +440,7 @@ async fn pump(
         .as_ref()
         .map(|v| peers_of(v).into_keys().collect())
         .unwrap_or_default();
-    let hello = json!({ "node": me, "at": Utc::now(), "follows": follows });
+    let hello = json!({ "node": me, "at": Timestamp::now(), "follows": follows });
     if !deliver(&tx, &mut opened, event("hello", &hello)).await {
         return;
     }
diff --git a/crates/data-avalanche-api/src/tables.rs b/crates/data-avalanche-api/src/tables.rs
index f520af9..3b85663 100644
--- a/crates/data-avalanche-api/src/tables.rs
+++ b/crates/data-avalanche-api/src/tables.rs
@@ -12,7 +12,6 @@ use arrow_schema::{Schema, SchemaRef};
 use axum::extract::{Path, RawQuery, State};
 use axum::http::{HeaderMap, StatusCode};
 use axum::response::Response;
-use chrono::{DateTime, Utc};
 use data_avalanche_cluster::WorkerFactory;
 use data_avalanche_config::{Pipeline, SourceType};
 use data_avalanche_core::{
@@ -20,6 +19,7 @@ use data_avalanche_core::{
 };
 use futures_util::FutureExt;
 use futures_util::future::{BoxFuture, Shared};
+use jiff::Timestamp;
 use serde_json::{Value, json};
 
 use crate::live::live;
@@ -42,7 +42,7 @@ pub const FACTS_WITHIN: Duration = Duration::from_secs(10);
 struct Read {
     facts: Option<TableFacts>,
     schema: Option<SchemaRef>,
-    at: DateTime<Utc>,
+    at: Timestamp,
     /// The config generation it was read under: a reload may move the table.
     generation: u64,
     kept: Instant,
@@ -188,7 +188,7 @@ async fn read_sink(
     generation: u64,
 ) -> Result<Read, String> {
     let sink = factory.build(p)?.sink;
-    let at = Utc::now();
+    let at = Timestamp::now();
     let (facts, state) = tokio::join!(sink.facts(table), sink.table_state(table));
     Ok(Read {
         facts: facts.map_err(|e| e.to_string())?,
@@ -387,7 +387,7 @@ pub(crate) async fn get(
         &json!({
             "pipeline": p.id,
             "table": name,
-            "as_of": Utc::now(),
+            "as_of": Timestamp::now(),
             "node": holder,
             "live": live_table,
             "live_error": live_error,
@@ -484,7 +484,7 @@ fn listed_state(t: &Value) -> &'static str {
 async fn stored(node: &Node, p: &Pipeline) -> Result<Vec<Value>, String> {
     let docs = (node.docs)(p).map_err(|e| format!("the state location: {e}"))?;
     let halts = docs.halts().await.map_err(|e| e.to_string())?;
-    Ok(crate::live::stored(p, &halts, Utc::now()))
+    Ok(crate::live::stored(p, &halts, Timestamp::now()))
 }
 
 /// One pipeline's tables, each with its pipeline and node, and why the holder couldn't be asked:
@@ -625,7 +625,7 @@ pub(crate) async fn all(
     body(
         StatusCode::OK,
         &json!({
-            "as_of": Utc::now(),
+            "as_of": Timestamp::now(),
             "counts": counts,
             "tables": tables,
             "unreachable": unreachable,
@@ -650,6 +650,7 @@ mod tests {
     use data_avalanche_pipeline::{Phase, SnapshotProgress, TableCommit, WorkerStatus};
     use data_avalanche_state::{Holder, SnapshotJobDoc, TableHalt};
     use data_avalanche_testkit::{FakeSource, MemorySink, SinkOp};
+    use jiff::SignedDuration;
     use tokio::sync::watch;
 
     use super::*;
@@ -716,12 +717,12 @@ mod tests {
         })
         .await
         .unwrap();
-        let now = Utc::now();
+        let now = Timestamp::now();
         for (i, tables) in [vec![t("orders")], vec![t("items")], vec![t("orders")]]
             .into_iter()
             .enumerate()
         {
-            let at = now + chrono::Duration::seconds(i as i64);
+            let at = now + SignedDuration::from_secs(i as i64);
             let job = SnapshotJobDoc::new(format!("orders~000{i}"), tables, "ops".into(), at);
             docs.create_snapshot_job(&job).await.unwrap();
         }
@@ -775,7 +776,7 @@ mod tests {
         let read = |kept| Read {
             facts: None,
             schema: None,
-            at: Utc::now(),
+            at: Timestamp::now(),
             generation: 1,
             kept,
         };
@@ -1121,7 +1122,7 @@ mod tests {
                 rows_copied: 0,
                 files: Some(files),
             },
-            at: Utc::now(),
+            at: Timestamp::now(),
             took: std::time::Duration::ZERO,
         }
     }
@@ -1135,7 +1136,7 @@ mod tests {
         let mut w = WorkerStatus {
             phase: Phase::Streaming,
             unsynced_since_micros: Some(
-                (Utc::now() - chrono::Duration::seconds(behind)).timestamp_micros(),
+                (Timestamp::now() - SignedDuration::from_secs(behind)).as_microsecond(),
             ),
             tracked: [t("orders"), t("items"), t("events"), t("quiet")].into(),
             copied: [t("dumped")].into(),
@@ -1277,7 +1278,7 @@ mod tests {
             incarnation: 1,
         };
         lone.leases
-            .acquire("orders", &holder, Duration::from_secs(30), Utc::now())
+            .acquire("orders", &holder, Duration::from_secs(30), Timestamp::now())
             .await
             .unwrap();
         let (_, _, text) = request(addr, "GET", "/v1/tables", &[], "").await;
@@ -1395,7 +1396,7 @@ mod tests {
             incarnation: 1,
         };
         lone.leases
-            .acquire("orders", &holder, Duration::from_secs(30), Utc::now())
+            .acquire("orders", &holder, Duration::from_secs(30), Timestamp::now())
             .await
             .unwrap();
         let (code, _, text) = request(addr, "GET", "/v1/tables", &[], "").await;
diff --git a/crates/data-avalanche-api/src/test_support.rs b/crates/data-avalanche-api/src/test_support.rs
index 5a34884..439a273 100644
--- a/crates/data-avalanche-api/src/test_support.rs
+++ b/crates/data-avalanche-api/src/test_support.rs
@@ -127,7 +127,7 @@ pub(crate) fn basic_session(password: &str, ago: Duration) -> crate::session::Se
             user: "ops".into(),
             fingerprint: sealer.fingerprint(password),
         },
-        chrono::Utc::now().timestamp() - i64::try_from(ago.as_secs()).unwrap(),
+        jiff::Timestamp::now().as_second() - i64::try_from(ago.as_secs()).unwrap(),
     )
 }
 
@@ -282,7 +282,7 @@ pub(crate) async fn lone_with(file: PathBuf, text: &str, env: Arc<dyn Env + Send
     let leases = Leases::new(docs.clone());
     let generations = ConfigGenerations::new(docs.clone());
     let (first, _) = generations
-        .bootstrap_or_adopt(text, "node-a", chrono::Utc::now())
+        .bootstrap_or_adopt(text, "node-a", jiff::Timestamp::now())
         .await
         .unwrap();
     let key = FingerprintKey::from_bytes([1; 32]);
```

The binary: the anchor's time, the E2E and load tests':

```diff
diff --git a/crates/data-avalanche/Cargo.toml b/crates/data-avalanche/Cargo.toml
index 353022a..691226f 100644
--- a/crates/data-avalanche/Cargo.toml
+++ b/crates/data-avalanche/Cargo.toml
@@ -10,7 +10,7 @@ description = "The data-avalanche process: the CLI, the wiring of sources, sinks
 workspace = true
 
 [dependencies]
-chrono.workspace = true
+jiff.workspace = true
 clap.workspace = true
 data-avalanche-api.workspace = true
 data-avalanche-cluster.workspace = true
diff --git a/crates/data-avalanche/src/startup.rs b/crates/data-avalanche/src/startup.rs
index c6be82f..6689419 100644
--- a/crates/data-avalanche/src/startup.rs
+++ b/crates/data-avalanche/src/startup.rs
@@ -5,7 +5,6 @@ use std::collections::HashMap;
 use std::sync::{Arc, Mutex, PoisonError};
 use std::time::Duration;
 
-use chrono::Utc;
 use data_avalanche_config::{
     Cloud, ClusterAnchor, FingerprintKey, Globals, LockBackend, Pipeline, ResolvedConfig,
     StateLocation, check_cluster_anchor, load_str,
@@ -18,6 +17,7 @@ use data_avalanche_storage::{
     Backend, BucketSpec, Location, ObjectStoreVersioned, Timeouts, colocated_state, explicit_state,
     globals_state, open_bucket,
 };
+use jiff::Timestamp;
 use object_store::ObjectStore;
 
 use crate::run::Fatal;
@@ -197,7 +197,7 @@ pub(crate) async fn join(
         hash_algo: HashAlgo::Xxh3,
         fingerprint_key: *FingerprintKey::random().as_bytes(),
         established_by: node.to_owned(),
-        established_at: Utc::now(),
+        established_at: Timestamp::now(),
     };
     let anchor = establish_anchor(&globals, &proposal)
         .await
@@ -216,7 +216,7 @@ pub(crate) async fn join(
         return Err(Fatal::Config(crate::run::render(&report)));
     }
     let (generation, created) = ConfigGenerations::new(globals.clone())
-        .bootstrap_or_adopt(text, node, Utc::now())
+        .bootstrap_or_adopt(text, node, Timestamp::now())
         .await
         .map_err(|e| Fatal::Startup(format!("the config generation: {e}")))?;
     if !created && generation.text != text {
diff --git a/crates/data-avalanche/tests/e2e/cluster.rs b/crates/data-avalanche/tests/e2e/cluster.rs
index bcb542b..e6ee5e0 100644
--- a/crates/data-avalanche/tests/e2e/cluster.rs
+++ b/crates/data-avalanche/tests/e2e/cluster.rs
@@ -54,7 +54,8 @@ async fn a_killed_nodes_pipelines_are_taken_over() {
     assert_eq!(after[&c.e.test].1, epoch + 1);
     for (id, was) in &last {
         let now = c.e.lease_of(id).await.expect("a lease").doc;
-        let waited = (now.acquired_at - was.renewed_at).to_std().expect("after");
+        let waited =
+            std::time::Duration::try_from(now.acquired_at - was.renewed_at).expect("after");
         assert!(
             waited >= LEASE,
             "{id}: taken over {waited:?} after the last renewal"
diff --git a/crates/data-avalanche/tests/e2e/console_history.rs b/crates/data-avalanche/tests/e2e/console_history.rs
index 419d402..a62f242 100644
--- a/crates/data-avalanche/tests/e2e/console_history.rs
+++ b/crates/data-avalanche/tests/e2e/console_history.rs
@@ -5,8 +5,8 @@
 
 use std::time::Duration;
 
-use chrono::Utc;
 use data_avalanche_testkit::require_it;
+use jiff::Timestamp;
 use serde_json::Value;
 
 use crate::harness::{Doc, eventually};
@@ -82,7 +82,7 @@ async fn a_pipeline_s_history_follows_it_across_its_nodes() {
         !written.is_empty(),
         "the holder wrote lag samples before the kill: {before}"
     );
-    let killed = Utc::now().timestamp();
+    let killed = Timestamp::now().as_second();
     let i = c.index(&holder);
     assert!(!c.nodes[i].proc.take().unwrap().kill().await.success());
     c.settled().await;
diff --git a/crates/data-avalanche/tests/e2e/observability.rs b/crates/data-avalanche/tests/e2e/observability.rs
index 363cb7d..4ea77c3 100644
--- a/crates/data-avalanche/tests/e2e/observability.rs
+++ b/crates/data-avalanche/tests/e2e/observability.rs
@@ -5,8 +5,8 @@
 use std::collections::BTreeMap;
 use std::time::Duration;
 
-use chrono::{DateTime, SecondsFormat, Utc};
 use data_avalanche_testkit::require_it;
+use jiff::{SignedDuration, Timestamp};
 use serde_json::Value;
 use tokio::io::{AsyncReadExt, AsyncWriteExt};
 
@@ -229,12 +229,12 @@ async fn get(path: &str) -> Option<String> {
 
 /// The spans of the traces of `operation` that started since `since` (`GET /api/v3/traces`);
 /// none when Jaeger has none, or doesn't answer within 5 s.
-async fn traced(operation: &str, since: DateTime<Utc>) -> Vec<Span> {
-    let at = |t: DateTime<Utc>| t.to_rfc3339_opts(SecondsFormat::Secs, true);
+async fn traced(operation: &str, since: Timestamp) -> Vec<Span> {
+    let at = |t: Timestamp| t.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();
     let path = format!(
         "/api/v3/traces?query.service_name=data-avalanche&query.operation_name={operation}&query.start_time_min={}&query.start_time_max={}&query.num_traces=100",
-        at(since - chrono::Duration::seconds(5)),
-        at(Utc::now() + chrono::Duration::seconds(5)),
+        at(since - SignedDuration::from_secs(5)),
+        at(Timestamp::now() + SignedDuration::from_secs(5)),
     );
     let Ok(Some(answer)) = tokio::time::timeout(Duration::from_secs(5), get(&path)).await else {
         return Vec::new();
@@ -306,7 +306,7 @@ async fn the_flushes_commits_and_chunks_are_traced_to_the_collector() {
         },
     )
     .await;
-    let since = Utc::now();
+    let since = Timestamp::now();
     let mut p = e.start(&[]);
     p.ready().await;
     e.converged("items").await;
diff --git a/crates/data-avalanche/tests/load/report.rs b/crates/data-avalanche/tests/load/report.rs
index b1ee74e..9d800e1 100644
--- a/crates/data-avalanche/tests/load/report.rs
+++ b/crates/data-avalanche/tests/load/report.rs
@@ -29,7 +29,7 @@ pub fn record(run: &str, metric: &str, value: f64, unit: &str, target: Option<(&
         "unit": unit,
         "target": target.map(|(t, _)| t),
         "met": target.map(|(_, m)| m),
-        "at": chrono::Utc::now().to_rfc3339(),
+        "at": jiff::Timestamp::now().to_string(),
         "source": std::env::var("DATA_AVALANCHE_E2E_SOURCE").unwrap_or_else(|_| "postgres".into()),
     });
     println!("acceptance: {line}");
```

The workspace's `Cargo.toml` (chrono goes), the core's comment and the 1.1.1 release notes:

```diff
diff --git a/Cargo.toml b/Cargo.toml
index bbe30b8..dac7942 100644
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -32,7 +32,6 @@ data-avalanche-api = { path = "crates/data-avalanche-api" }
 thiserror = "2"
 serde = { version = "1", features = ["derive"] }
 serde_json = { version = "1", features = ["arbitrary_precision"] }
-chrono = { version = "0.4", default-features = false, features = ["std", "serde"] }
 jiff = { version = "1.1", default-features = false, features = ["std", "serde", "perf-inline"] }
 uuid = { version = "1", features = ["serde", "v4", "v7"] }
 proptest = "1"
diff --git a/crates/data-avalanche-core/src/value.rs b/crates/data-avalanche-core/src/value.rs
index f366fb7..362bbc6 100644
--- a/crates/data-avalanche-core/src/value.rs
+++ b/crates/data-avalanche-core/src/value.rs
@@ -50,7 +50,8 @@ pub enum ColumnValue {
         with_tz: bool,
     },
     /// Days since the Unix epoch — exactly Arrow `Date32`, so PG `±infinity` can clamp to `i32::MIN` /
-    /// `i32::MAX` (Q-M5-1). chrono's `NaiveDate` is too narrow for that.
+    /// `i32::MAX` (Q-M5-1). A calendar date (jiff's `civil::Date`, chrono's `NaiveDate`) is too
+    /// narrow for that.
     Date(i32),
     /// Signed microseconds of elapsed time (Q-M3-3): PG `time` is `0..=86_400_000_000`
     /// (`24:00:00` included), MySQL/MariaDB `TIME` is an interval of `-838:59:59..=838:59:59`.
diff --git a/doc/v1.1/README.md b/doc/v1.1/README.md
index f8eab5a..7f5d3d2 100644
--- a/doc/v1.1/README.md
+++ b/doc/v1.1/README.md
@@ -96,3 +96,10 @@ Collected as the milestones land, for the release's notes.
   longer counts its truncate.
 - **Rolling back to 1.1.0** (M17a): remove `lag_target` and `globals.console.attention` from the
   config first; 1.1.0 refuses them.
+- **A time's fraction carries only the digits it needs** (M17c): the state documents' and the
+  API's times read `2026-12-05T10:00:00.12Z` where 1.1.0 wrote `.120Z`. Each version reads the
+  other's, so an upgrade and a rollback read every document.
+- **A duration of a month or more is shown in days** (M17c): messages, the reload diff and the
+  resolved config show `90days` where 1.1.0 showed `2months 29days 2h 52m 48s`. The config's
+  durations read as before: the grammar is `humantime`'s, now our own (spec patch S-M17c), but
+  for a number split by a space (`1 0s`, which 1.1.0 read as `10s`), now refused.
```

- [ ] **Step 4: Run the tests, the live suites and the gates**

```bash
cargo test -p data-avalanche-state
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
cargo xtask audit --check
DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-state -p data-avalanche-pipeline -p data-avalanche-cluster -p data-avalanche-api -p data-avalanche-source-mysql
DATA_AVALANCHE_IT=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
```

Expected: the state crate's tests pass (127), the workspace's (1885), the live suites (1074 passed in the scratch workspace, the MySQL source's four TLS tests skipped there), the E2E suite on PostgreSQL and MySQL (69/69 each). No crate of ours depends on chrono or `humantime`:
`cargo tree -i chrono -e normal --depth 1` lists arrow's, parquet's, DataFusion's, delta-rs's (and
its kernel's), chrono-tz's and `object_store`'s, `cargo tree -i humantime -e normal --depth 1`
delta-rs's and `object_store`'s. The audit's chrono and `humantime` exceptions still match.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates doc/v1.1/README.md
git commit -m "feat(state,pipeline,cluster,api): our times on jiff; chrono leaves our dependencies (DA-DEP-6)"
```

## After the last task

Pause for the whole-branch review (on request). Then push `feat/claude/m17c-jiff` and open its PR
against `main`. When it merges: DA-DEP-6 ✅ in the gap tracker, M17c's index row merged.

## Deviations during execution

- **Task 1** ran as written; its review approved it with no Critical or Important finding. 188
  config tests, 1 882 workspace tests.
- **Task 2**: Step 1's `snapshot.rs` hunk put the new test between the ENUM test's doc comment
  (DA-SNAP-14) and its function, so the comment described the new test; moved back in one fix
  round (the task's commit amended, `7ae3902`). With the emulators the MySQL source's suite ran
  169/169, its TLS tests included (the scratch workspace had skipped those four).
- **Task 3** ran as written; its review approved it. 1 885 workspace tests, the live suites 1 078
  (every binary, `--no-fail-fast`), the E2E 69/69 on PostgreSQL (848 s) and MySQL (792 s). No crate
  of ours depends on chrono or `humantime`.
- **The whole-branch review** (Opus) found no Critical issue and one Important one, fixed in one
  wave (`8196f77`) and re-reviewed. It ran our grammar against `humantime` 2.4.0 on 3 million
  random texts (no value differs; the only texts one reads and the other doesn't are D-M17c.1's)
  and read chrono 0.4.45's and `jiff` 1.1.0's RFC 3339 side by side (each reads what the other
  writes):
  - `jiff` parses ISO 8601's six-digit years, which chrono's RFC 3339 refused, so
    `GET /v1/history?until=-009999-01-02T01:59:59Z` panicked subtracting an hour from
    `Timestamp::MIN`: the API's `since` and `until` refuse a time before year 0000 with a 400, as
    1.1.0 did.

  And from the review's minors and the tasks' deferred ones:
  - a session's end and the history's retention cutoff add and subtract with checked arithmetic,
    as the prunes do, so no config value can overflow them;
  - D-M17c.1's change pinned: `1 0s` refused, `1.0001h` read as 3600.36 s;
  - two comments in `ctx.rs` quote our `unknown unit "…"`, not `humantime`'s wording;
  - `jiff.workspace` in alphabetical order in six crates' `Cargo.toml`;
  - the 1.1.1 release notes: rolling back with a duration only 1.1.1 reads; an API time past
    9999-12-30T22:00Z is a 400 where 1.1.0 read it (left so: clamping it needs a parser of our
    own; the console never sends it).

  Left as ruled: fractions longer than 38 digits are refused as too large (`humantime` refused
  them too); the binlog's TIMESTAMP text path gets no pre-1970 or year-9999 test (it is unsigned,
  1970–2038); `t.year() as u16` is unchanged and unreachable below year 0; test modules' import
  grouping stays as rustfmt leaves it; `jiff` reads more RFC 3339 and ISO 8601 forms than chrono
  (`T13:55Z`, `+0000`, `[UTC]`), each as the right time. After the wave: 1 886 workspace tests, the
  API's live suite 246, the E2E 69/69 on PostgreSQL (792 s) and MySQL (843 s).
