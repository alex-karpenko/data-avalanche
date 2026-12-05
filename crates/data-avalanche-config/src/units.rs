//! Value types with a text grammar of their own: durations (§4.1), byte sizes (§4.2), `host:port`.

use std::fmt;
use std::net::Ipv6Addr;
use std::str::FromStr;
use std::time::Duration;

use serde::{Serialize, Serializer};

/// A text that is not a byte size (config §4.2).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ByteSizeError(String);

/// A text that is not `host:port`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct HostPortError(String);

/// A duration's units (config §4.1), each with its spellings and its length in nanoseconds. A month
/// is 30.44 days and a year 365.25 days, as `humantime` reads them, which the grammar keeps.
const DURATION_UNITS: [(&[&str], u128); 10] = [
    (&["ns", "nsec", "nanos"], 1),
    (&["us", "µs", "usec"], 1_000),
    (&["ms", "msec", "millis"], 1_000_000),
    (&["s", "sec", "secs", "second", "seconds"], NANOS_PER_SEC),
    (
        &["m", "min", "mins", "minute", "minutes"],
        60 * NANOS_PER_SEC,
    ),
    (&["h", "hr", "hrs", "hour", "hours"], 3_600 * NANOS_PER_SEC),
    (&["d", "day", "days"], 86_400 * NANOS_PER_SEC),
    (
        &["w", "wk", "wks", "week", "weeks"],
        604_800 * NANOS_PER_SEC,
    ),
    (&["M", "month", "months"], 2_630_016 * NANOS_PER_SEC),
    (
        &["y", "yr", "yrs", "year", "years"],
        31_557_600 * NANOS_PER_SEC,
    ),
];

const NANOS_PER_SEC: u128 = 1_000_000_000;

/// Parses a duration (config §4.1): one or more terms, each a number and its unit (`200ms`, `5s`,
/// `1h30m`, `1h 30m`, `2.5s`, `30d`), which add up. A number may have a fraction, which must come
/// to a whole number of nanoseconds; spaces may separate the terms, and a number from its unit. A
/// bare integer is not a duration, except `0`, which `schema_evolution.rescan_interval` uses to
/// mean "disabled".
pub(crate) fn parse_duration(text: &str) -> Result<Duration, String> {
    if text == "0" {
        return Ok(Duration::ZERO);
    }
    if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{text:?} has no unit; write e.g. \"{text}s\""));
    }
    let not = |why: &str| format!("{text:?} is not a duration: {why}");
    let mut rest = text.trim_start();
    if rest.is_empty() {
        return Err(not("it is empty"));
    }
    let mut total: u128 = 0;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return Err(not("expected a number"));
        }
        let (whole, after) = rest.split_at(digits);
        let (fraction, after) = match after.strip_prefix('.') {
            Some(f) => {
                let n = f.bytes().take_while(u8::is_ascii_digit).count();
                if n == 0 {
                    return Err(not("expected digits after the point"));
                }
                f.split_at(n)
            }
            None => ("", after),
        };
        let after = after.trim_start();
        let letters = after
            .char_indices()
            .find(|(_, c)| !(c.is_ascii_alphabetic() || *c == 'µ'))
            .map_or(after.len(), |(i, _)| i);
        let (unit, after) = after.split_at(letters);
        let Some((_, nanos)) = DURATION_UNITS
            .iter()
            .find(|(names, _)| names.contains(&unit))
        else {
            return Err(if unit.is_empty() {
                not("a number needs a unit, e.g. 10s or 200ms")
            } else {
                not(&format!(
                    "unknown unit {unit:?}; use ns, us, ms, s, m, h, d, w, M or y"
                ))
            });
        };
        let too_large = || not("it is too large");
        let whole: u128 = whole.parse().map_err(|_| too_large())?;
        let mut term = whole.checked_mul(*nanos).ok_or_else(too_large)?;
        if !fraction.is_empty() {
            let scale = 10u128
                .checked_pow(fraction.len() as u32)
                .ok_or_else(too_large)?;
            let part: u128 = fraction.parse().map_err(|_| too_large())?;
            let scaled = part.checked_mul(*nanos).ok_or_else(too_large)?;
            if scaled % scale != 0 {
                return Err(not("its fraction is finer than a nanosecond"));
            }
            term = term.checked_add(scaled / scale).ok_or_else(too_large)?;
        }
        total = total.checked_add(term).ok_or_else(too_large)?;
        rest = after.trim_start();
    }
    let secs = u64::try_from(total / NANOS_PER_SEC).map_err(|_| not("it is too large"))?;
    Ok(Duration::new(secs, (total % NANOS_PER_SEC) as u32))
}

/// The text form of a duration (`15s`, `1h 30m`, `2days 3h`, `1s 500ms`), for messages, the reload
/// diff and the resolved config; [`parse_duration`] reads it back to the same value.
pub(crate) fn format_duration(d: Duration) -> String {
    if d.is_zero() {
        return "0s".to_owned();
    }
    let secs = d.as_secs();
    let nanos = d.subsec_nanos();
    let days = secs / 86_400;
    let mut parts = Vec::new();
    match days {
        0 => {}
        1 => parts.push("1day".to_owned()),
        n => parts.push(format!("{n}days")),
    }
    for (value, unit) in [
        (secs / 3_600 % 24, "h"),
        (secs / 60 % 60, "m"),
        (secs % 60, "s"),
        (u64::from(nanos / 1_000_000), "ms"),
        (u64::from(nanos / 1_000 % 1_000), "us"),
        (u64::from(nanos % 1_000), "ns"),
    ] {
        if value > 0 {
            parts.push(format!("{value}{unit}"));
        }
    }
    parts.join(" ")
}

/// `#[serde(serialize_with = "crate::units::ser_duration")]`: a duration serializes as its text form.
pub(crate) fn ser_duration<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&format_duration(*d))
}

/// A byte count (§4.2): `512MiB`, `256MB`, `1GiB`, or a bare integer meaning bytes. Binary
/// (`KiB`/`MiB`/`GiB`) and decimal (`KB`/`MB`/`GB`) units are both accepted and are not equal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(pub u64);

impl ByteSize {
    pub const KIB: u64 = 1 << 10;
    pub const MIB: u64 = 1 << 20;
    pub const GIB: u64 = 1 << 30;

    pub fn bytes(self) -> u64 {
        self.0
    }
}

const UNITS: [(&str, u64); 6] = [
    ("KiB", ByteSize::KIB),
    ("MiB", ByteSize::MIB),
    ("GiB", ByteSize::GIB),
    ("KB", 1_000),
    ("MB", 1_000_000),
    ("GB", 1_000_000_000),
];

impl FromStr for ByteSize {
    type Err = ByteSizeError;

    fn from_str(text: &str) -> Result<Self, ByteSizeError> {
        let digits = text.bytes().take_while(u8::is_ascii_digit).count();
        let (number, unit) = text.split_at(digits);
        let bad = || {
            ByteSizeError(format!(
                "{text:?} is not a byte size; write e.g. 512MiB, 256MB or a number of bytes"
            ))
        };
        if number.is_empty() {
            return Err(bad());
        }
        let n: u64 = number.parse().map_err(|_| bad())?;
        let factor = if unit.is_empty() {
            1
        } else {
            UNITS
                .iter()
                .find(|(u, _)| *u == unit)
                .map(|(_, f)| *f)
                .ok_or_else(bad)?
        };
        n.checked_mul(factor)
            .map(ByteSize)
            .ok_or_else(|| ByteSizeError(format!("{text:?} is too large")))
    }
}

impl fmt::Display for ByteSize {
    /// The largest unit that divides the value exactly (`512MiB`, `512MB`), else plain bytes.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let units = [
            ("GiB", Self::GIB),
            ("MiB", Self::MIB),
            ("GB", 1_000_000_000),
            ("MB", 1_000_000),
            ("KiB", Self::KIB),
            ("KB", 1_000),
        ];
        for (unit, factor) in units {
            if self.0 != 0 && self.0.is_multiple_of(factor) {
                return write!(f, "{}{unit}", self.0 / factor);
            }
        }
        write!(f, "{}", self.0)
    }
}

/// `host:port` (§6.3 `api.address`, `memberlist.join_members`): an IPv4 address, a DNS name, or a
/// bracketed IPv6 address (`[::1]:8080`), then a port in 1..=65535.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HostPort {
    pub host: String,
    pub port: u16,
}

impl FromStr for HostPort {
    type Err = HostPortError;

    fn from_str(text: &str) -> Result<Self, HostPortError> {
        let bad = |why: &str| HostPortError(format!("{text:?} is not host:port: {why}"));
        let (host, port) = if let Some(rest) = text.strip_prefix('[') {
            let (h, p) = rest
                .split_once("]:")
                .ok_or_else(|| bad("expected [ipv6]:port"))?;
            h.parse::<Ipv6Addr>()
                .map_err(|_| bad("not an IPv6 address in brackets"))?;
            (h, p)
        } else {
            let (h, p) = text.rsplit_once(':').ok_or_else(|| bad("missing :port"))?;
            if h.contains(':') {
                return Err(bad("put an IPv6 address in brackets"));
            }
            (h, p)
        };
        if host.is_empty() {
            return Err(bad("empty host"));
        }
        let port: u16 = port.parse().map_err(|_| bad("port is not 1..=65535"))?;
        if port == 0 {
            return Err(bad("port is not 1..=65535"));
        }
        Ok(Self {
            host: host.to_string(),
            port,
        })
    }
}

impl fmt::Display for HostPort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

impl Serialize for HostPort {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_need_a_unit_except_zero() {
        assert_eq!(parse_duration("200ms").unwrap(), Duration::from_millis(200));
        assert_eq!(parse_duration("1h30m").unwrap(), Duration::from_secs(5400));
        assert_eq!(
            parse_duration("30d").unwrap(),
            Duration::from_secs(30 * 86_400)
        );
        assert_eq!(parse_duration("60m").unwrap(), Duration::from_secs(3600));
        assert_eq!(parse_duration("0").unwrap(), Duration::ZERO);
        assert!(parse_duration("30").unwrap_err().contains("no unit"));
        assert!(parse_duration("5 parsecs").is_err());
        assert!(parse_duration("").is_err());
        assert_eq!(format_duration(Duration::from_secs(15)), "15s");
    }

    /// The grammar of config §4.1, which `humantime` 2.4 read before: every spelling of every
    /// unit, terms with and without spaces, fractions.
    #[test]
    fn durations_read_every_unit_and_its_spellings() {
        let ns = |n: u64| Duration::from_nanos(n);
        let s = Duration::from_secs;
        for (text, want) in [
            ("1ns", ns(1)),
            ("1nsec", ns(1)),
            ("1nanos", ns(1)),
            ("1us", ns(1_000)),
            ("1µs", ns(1_000)),
            ("1usec", ns(1_000)),
            ("1ms", ns(1_000_000)),
            ("1msec", ns(1_000_000)),
            ("1millis", ns(1_000_000)),
            ("1s", s(1)),
            ("1sec", s(1)),
            ("2secs", s(2)),
            ("1second", s(1)),
            ("2seconds", s(2)),
            ("1m", s(60)),
            ("1min", s(60)),
            ("3mins", s(180)),
            ("1minute", s(60)),
            ("2minutes", s(120)),
            ("1h", s(3_600)),
            ("1.0001h", Duration::new(3_600, 360_000_000)),
            ("1hr", s(3_600)),
            ("2hrs", s(7_200)),
            ("1hour", s(3_600)),
            ("2hours", s(7_200)),
            ("1d", s(86_400)),
            ("1day", s(86_400)),
            ("2days", s(172_800)),
            ("1w", s(604_800)),
            ("1wk", s(604_800)),
            ("2wks", s(1_209_600)),
            ("1week", s(604_800)),
            ("2weeks", s(1_209_600)),
            ("1M", s(2_630_016)),
            ("1month", s(2_630_016)),
            ("2months", s(5_260_032)),
            ("1y", s(31_557_600)),
            ("1yr", s(31_557_600)),
            ("2yrs", s(63_115_200)),
            ("1year", s(31_557_600)),
            ("2years", s(63_115_200)),
            ("1h 30m", s(5_400)),
            ("1m30s", s(90)),
            ("5 s", s(5)),
            (" 1h  30m ", s(5_400)),
            ("1.5s", ns(1_500_000_000)),
            ("0.5h", s(1_800)),
            ("2.25ms", ns(2_250_000)),
            ("0s", Duration::ZERO),
        ] {
            assert_eq!(parse_duration(text), Ok(want), "{text:?}");
        }
    }

    #[test]
    fn durations_refuse_what_is_not_one() {
        for (text, why) in [
            ("", "empty"),
            ("   ", "empty"),
            ("30", "no unit"),
            ("1h30", "needs a unit"),
            ("1 0s", "needs a unit"),
            ("5S", "unknown unit \"S\""),
            ("1micros", "unknown unit \"micros\""),
            ("+5s", "expected a number"),
            ("-5s", "expected a number"),
            ("5s,", "expected a number"),
            ("1.s", "digits after the point"),
            ("1.5ns", "finer than a nanosecond"),
            ("0.0000000001s", "finer than a nanosecond"),
            ("99999999999999999999999y", "too large"),
            ("600000000000y", "too large"),
        ] {
            let err = parse_duration(text).unwrap_err();
            assert!(err.contains(why), "{text:?}: {err}");
        }
    }

    /// The text form names days, hours, minutes, seconds and their fractions, as `humantime` did
    /// below a month; [`parse_duration`] reads each back to the same value.
    #[test]
    fn durations_format_and_read_back() {
        for (d, text) in [
            (Duration::ZERO, "0s"),
            (Duration::from_secs(15), "15s"),
            (Duration::from_secs(90), "1m 30s"),
            (Duration::from_secs(3_600), "1h"),
            (Duration::from_secs(5_400), "1h 30m"),
            (Duration::from_secs(86_400), "1day"),
            (Duration::from_secs(30 * 86_400), "30days"),
            (Duration::from_secs(90 * 86_400 + 3_600), "90days 1h"),
            (Duration::from_millis(200), "200ms"),
            (Duration::from_millis(1_500), "1s 500ms"),
            (Duration::new(1, 2_003_004), "1s 2ms 3us 4ns"),
        ] {
            assert_eq!(format_duration(d), text);
            assert_eq!(parse_duration(text), Ok(d), "{text:?}");
        }
    }

    #[test]
    fn byte_sizes_distinguish_binary_and_decimal_units() {
        assert_eq!("512MiB".parse::<ByteSize>().unwrap().bytes(), 536_870_912);
        assert_eq!("512MB".parse::<ByteSize>().unwrap().bytes(), 512_000_000);
        assert_eq!("1GiB".parse::<ByteSize>().unwrap().bytes(), 1 << 30);
        assert_eq!("4096".parse::<ByteSize>().unwrap().bytes(), 4096);
        for bad in [
            "",
            "MiB",
            "1.5GiB",
            "512 MiB",
            "512mib",
            "-1",
            "1TiB",
            "99999999999GiB",
        ] {
            assert!(bad.parse::<ByteSize>().is_err(), "{bad:?}");
        }
        assert_eq!(ByteSize(536_870_912).to_string(), "512MiB");
        assert_eq!(ByteSize(512_000_000).to_string(), "512MB");
        assert_eq!(ByteSize(4096).to_string(), "4KiB");
        assert_eq!(ByteSize(1001).to_string(), "1001");
    }

    #[test]
    fn host_port_accepts_names_ipv4_and_bracketed_ipv6() {
        let hp: HostPort = "0.0.0.0:8080".parse().unwrap();
        assert_eq!((hp.host.as_str(), hp.port), ("0.0.0.0", 8080));
        let hp: HostPort = "cdc-headless.svc.cluster.local:7946".parse().unwrap();
        assert_eq!(hp.port, 7946);
        let hp: HostPort = "[::1]:9000".parse().unwrap();
        assert_eq!(hp.host, "::1");
        assert_eq!(hp.to_string(), "[::1]:9000");
        for bad in ["host", ":80", "h:0", "h:70000", "::1:80", "[zz]:1", "[::1]"] {
            assert!(bad.parse::<HostPort>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn byte_size_error_display_text() {
        assert_eq!(
            "12XB".parse::<ByteSize>().unwrap_err().to_string(),
            "\"12XB\" is not a byte size; write e.g. 512MiB, 256MB or a number of bytes"
        );
    }

    #[test]
    fn host_port_error_display_text() {
        assert_eq!(
            "host:99999".parse::<HostPort>().unwrap_err().to_string(),
            "\"host:99999\" is not host:port: port is not 1..=65535"
        );
    }
}
