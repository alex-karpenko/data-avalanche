---
updated: 2027-01-01
domain: Data Types
tags: [data-types, mapping, arrow, iceberg, delta-lake, multi-sink, postgres, mysql, mariadb, cdc, protobuf, upsert, kafka-source]
resolves: [G-18, DA-TYPE-8, DA-SINK-19, DA-SRC-42]
sources: []
---

# Data Type Mapping: Sources → ColumnValue → Arrow → Sink (Iceberg | Delta)

## Overview

Type mapping in this CDC system is **not a single step** — it is three sequential hops, each
owned by a distinct pipeline layer. Understanding the chain is the prerequisite for designing
each hop correctly.

```
PostgreSQL wire (OID + binary)    ─┐
                                   ├─► [Decode] ──► ColumnValue ──► [Accumulate] ──► Arrow DataType ──► [Sink] ──► Iceberg Type
MySQL binlog (column type code)   ─┘                                   + logical tag             └──► Delta Type
                                        Phase 2          Phase 3                        Phase 4
                                     source-specific   source-agnostic             per-sink (sink.type):
                                     per-crate          Rust code                  iceberg-rust / delta-rs
```

**Hop 1 (Decode):** our pgoutput decoder (over the `pgwire-replication` transport) and the
`mysql_async` / `mysql_common` binlog row decoder (S-MY probes) decode the wire
binary into `ColumnValue` variants. A Kafka source's `decode` (`data-avalanche-codec`) reads
Connect-typed messages (JSON, Avro, Protobuf) the same way: see *Hop 1 for a Kafka source*
below. All source-specific type knowledge lives here.

**Hop 2 (Accumulate):** `BatchAccumulator` maps each `ColumnValue` variant to an Arrow
`ArrayBuilder` and produces a typed `RecordBatch`. This hop must know the Arrow `DataType`
for each column — derived from the `ColumnValue` variant plus column metadata loaded during
schema resolution.

**Hop 3 (Sink):** the pipeline's sink (`sink.type`) translates the canonical Arrow `Schema` into
its table format's schema when creating or evolving a table — **3a** Iceberg via `iceberg-rust`,
**3b** Delta Lake via `delta-rs`. Where Arrow alone is ambiguous, the accumulator attaches a
**logical type tag** in field metadata (`data-avalanche.logical`, see "Logical type tags" below); the
accumulator never knows the target format, and any value conversion a format needs (e.g. uuid →
string for Delta) happens inside that sink. See `Multi_Sink_Architecture_and_Delta_Lake.md` §6.5.

---

## Required Extensions to the `ColumnValue` Enum

The current enum in `Data-Flow.md` has four gaps that block correct mapping:

```rust
// CURRENT (from Data-Flow.md) — has gaps:
ColumnValue = Null
            | Bool(bool)
            | Int16(i16) | Int32(i32) | Int64(i64)
            | Float32(f32) | Float64(f64)
            | Numeric(Decimal)
            | Text(String)
            | Bytes(Vec<u8>)
            | Timestamp(DateTime<Utc>)     // ⚠ Gap A: no tz-awareness flag
            | Date(NaiveDate)
            | Uuid(Uuid)
            | Json(serde_json::Value)
            | Array(Vec<ColumnValue>)      // ⚠ Gap B: no element type annotation

// PROPOSED — four additions:
ColumnValue = Null
            | Bool(bool)
            | Int16(i16) | Int32(i32) | Int64(i64)
            | UInt64(u64)                             // ➕ Gap C: MySQL UNSIGNED BIGINT
            | Float32(f32) | Float64(f64)
            | Numeric(Decimal)
            | Text(String)
            | Bytes(Vec<u8>)
            | Timestamp { value: DateTime<Utc>, with_tz: bool }  // ➕ Gap A fixed
            | Date(NaiveDate)
            | Time(NaiveTime)                         // ➕ Gap D: TIME columns (PG + MySQL); landed as Time(i64), Q-M3-3
            | Uuid(Uuid)
            | Json(serde_json::Value)
            | Array { element_type: ColumnValueType, values: Vec<ColumnValue> }  // ➕ Gap B fixed

// ColumnValueType mirrors the ColumnValue variants at the type level (no payload):
ColumnValueType = NullType | BoolType | Int16Type | Int32Type | Int64Type
                | Float32Type | Float64Type | NumericType(u8, i8)
                | TextType | BytesType | TimestampType | DateType | TimeType
                | UuidType | JsonType | ArrayType(Box<ColumnValueType>)
```

**Why each extension matters:**

| Gap | Impact if missing |
|-----|-------------------|
| A — `Timestamp` tz-awareness | PG `timestamp` and `timestamptz` both fold into `DateTime<Utc>`, losing the "no timezone" distinction; Iceberg gets `timestamptz` for both, which is semantically wrong for naive timestamps |
| B — `Array` element type | Accumulator cannot build a typed `arrow::array::ListBuilder<T>` without knowing `T`; would have to fall back to opaque `LargeUtf8`, defeating columnar analytics |
| C — `UInt64` | MySQL `BIGINT UNSIGNED` has a value range 0..2⁶⁴−1 which overflows `i64`; silently truncating is a correctness bug |
| D — `Time(NaiveTime)` | PG `time` and MySQL `TIME` have no date component; forcing into `Timestamp` requires an arbitrary epoch date and produces misleading data |

**Representation (v1, 2026-09-26):** `Timestamp` carries `micros: i64` and `Date` carries `i32` days since
the Unix epoch, exactly the ranges of Arrow `Timestamp(Microsecond)` and `Date32`. chrono's
`DateTime`/`NaiveDate` are narrower, so they couldn't hold the clamped edge values below.

---

## PostgreSQL Type Mapping

Column type information arrives via the pgoutput **Relation** message (OID per column). The
`pgwire-replication` crate exposes the OID; the decode layer must implement the table below.

### Core Types

| PostgreSQL Type | OID | ColumnValue Variant | Arrow DataType | Iceberg Type | Notes |
|----------------|-----|--------------------|--------------|-----------|----|
| `boolean` | 16 | `Bool(bool)` | `Boolean` | `boolean` | |
| `smallint` / `int2` | 21 | `Int16(i16)` | `Int16` | `int` | Iceberg `int` is 32-bit; widening is lossless |
| `integer` / `int4` | 23 | `Int32(i32)` | `Int32` | `int` | |
| `bigint` / `int8` | 20 | `Int64(i64)` | `Int64` | `long` | |
| `real` / `float4` | 700 | `Float32(f32)` | `Float32` | `float` | |
| `double precision` / `float8` | 701 | `Float64(f64)` | `Float64` | `double` | |
| `numeric(P,S)` / `decimal(P,S)` | 1700 | `Numeric(Decimal)` | `Decimal128(P, S)` | `decimal(P, S)` | ⚠ See precision cap note |
| `money` | 790 | `Numeric(Decimal)` | `Decimal128(19, 2)` | `decimal(19, 2)` | Fixed scale 2; locale-dependent symbol stripped |
| `char(n)` | 1042 | `Text(String)` | `Utf8` | `string` | Trailing spaces stripped before encoding |
| `varchar(n)` / `character varying` | 1043 | `Text(String)` | `Utf8` | `string` | |
| `text` | 25 | `Text(String)` | `Utf8` | `string` | |
| `"char"` (single-byte internal) | 18 | `Int16(i16)` | `Int8` | `int` | Internal PG type; rare in user tables |
| `name` | 19 | `Text(String)` | `Utf8` | `string` | Internal PG type; max 63 bytes |
| `bytea` | 17 | `Bytes(Vec<u8>)` | `Binary` | `binary` | |
| `oid` | 26 | `Int64(i64)` | `Int64` | `long` | Technically u32; widened to avoid sign issues |
| `oid8` (19+) | 6437 | `UInt64(u64)` | `Decimal128(20, 0)` | `decimal(20, 0)` | 64-bit unsigned (DA-TYPE-8); as MySQL `BIGINT UNSIGNED` |

The reg-types (`regclass`, `regtype`, …, and PostgreSQL 19's `regdatabase`, 6490) are kept as text.

### Date and Time Types

| PostgreSQL Type | OID | ColumnValue Variant | Arrow DataType | Iceberg Type | Notes |
|----------------|-----|--------------------|--------------|-----------|----|
| `date` | 1082 | `Date(i32)` | `Date32` | `date` | Days since Unix epoch; `±infinity` clamps (see Date/time edge values) |
| `time` | 1083 | `Time(i64)` | `Time64(Microsecond)` | `time` | Signed microseconds; `24:00:00` is 86 400 000 000 (see Date/time edge values) |
| `timetz` / `time with time zone` | 1266 | `Text(String)` | `Utf8` | `string` | ⚠ No Arrow/Iceberg equivalent; serialized as ISO-8601 |
| `timestamp` | 1114 | `Timestamp { value, with_tz: false }` | `Timestamp(Microsecond, None)` | `timestamp` | No timezone; microsecond precision |
| `timestamptz` / `timestamp with time zone` | 1184 | `Timestamp { value, with_tz: true }` | `Timestamp(Microsecond, Some("UTC"))` | `timestamptz` | PG always stores UTC internally |
| `interval` | 1186 | `Text(String)` | `Utf8` | `string` | ⚠ No Iceberg equivalent; ISO-8601 duration string (e.g. `P1Y2M3DT4H5M6S`) |

### Text-Serialized Types (No Direct Analogue in Iceberg)

These types have no Iceberg counterpart. They are decoded to their canonical text
representation and stored as `string`. This preserves all data and remains queryable
via SQL `LIKE` and `CAST` in engines like Spark or Trino.

| PostgreSQL Type | OID | ColumnValue | Arrow | Iceberg | Serialization format |
|----------------|-----|------------|-------|---------|---------------------|
| `inet` | 869 | `Text(String)` | `Utf8` | `string` | CIDR notation, e.g. `192.168.1.1` or `::1` |
| `cidr` | 650 | `Text(String)` | `Utf8` | `string` | Network address, e.g. `192.168.0.0/24` |
| `macaddr` | 829 | `Text(String)` | `Utf8` | `string` | `xx:xx:xx:xx:xx:xx` |
| `macaddr8` | 774 | `Text(String)` | `Utf8` | `string` | `xx:xx:xx:xx:xx:xx:xx:xx` |
| `point` | 600 | `Text(String)` | `Utf8` | `string` | `(x,y)` |
| `line` | 628 | `Text(String)` | `Utf8` | `string` | `{A,B,C}` |
| `lseg` | 601 | `Text(String)` | `Utf8` | `string` | `[(x1,y1),(x2,y2)]` |
| `box` | 603 | `Text(String)` | `Utf8` | `string` | `(x1,y1),(x2,y2)` |
| `path` | 602 | `Text(String)` | `Utf8` | `string` | `((x1,y1),...)` or `[(x1,y1),...]` |
| `polygon` | 604 | `Text(String)` | `Utf8` | `string` | `((x1,y1),(x2,y2),...)` |
| `circle` | 718 | `Text(String)` | `Utf8` | `string` | `<(x,y),r>` |
| `int4range` | 3904 | `Text(String)` | `Utf8` | `string` | `[lower,upper)` |
| `int8range` | 3926 | `Text(String)` | `Utf8` | `string` | `[lower,upper)` |
| `numrange` | 3906 | `Text(String)` | `Utf8` | `string` | `[lower,upper)` |
| `tsrange` | 3908 | `Text(String)` | `Utf8` | `string` | ISO-8601 bounds |
| `tstzrange` | 3910 | `Text(String)` | `Utf8` | `string` | ISO-8601 bounds with UTC offset |
| `daterange` | 3912 | `Text(String)` | `Utf8` | `string` | `[lower,upper)` |
| `tsvector` | 3614 | `Text(String)` | `Utf8` | `string` | PG text-search representation |
| `tsquery` | 3615 | `Text(String)` | `Utf8` | `string` | PG text-search query |
| `xml` | 142 | `Text(String)` | `Utf8` | `string` | Raw XML |

### Structured and Special Types

| PostgreSQL Type | OID | ColumnValue | Arrow | Iceberg | Notes |
|----------------|-----|------------|-------|---------|-------|
| `uuid` | 2950 | `Uuid(Uuid)` | `FixedSizeBinary(16)` | `uuid` | Stored as 16 raw bytes; iceberg-rust maps `FixedSizeBinary(16)` → `uuid` |
| `json` | 114 | `Json(serde_json::Value)` | `Utf8` | `string` | Serialized as compact JSON string; numbers keep every digit (serde_json `arbitrary_precision`, Q-M5-11) |
| `jsonb` | 3802 | `Json(serde_json::Value)` | `Utf8` | `string` | Semantically same as json after decode; its `numeric` numbers keep every digit (Q-M5-11) |
| `bit(n)` | 1560 | `Bytes(Vec<u8>)` | `Binary` | `fixed(⌈n/8⌉)` | MSB-first packed |
| `varbit(n)` | 1562 | `Bytes(Vec<u8>)` | `Binary` | `binary` | PostgreSQL's binary form: a 4-byte big-endian bit count, then the bits packed MSB-first, the last byte zero-padded (Q-M5-9) |
| User-defined `ENUM` | varies | `Text(String)` | `Utf8` | `string` | pgoutput sends the label string, not the OID index |
| `hstore` | 16935 (ext) | `Json(serde_json::Value)` | `Utf8` | `string` | Decoded as `{"key":"val"}` JSON object |
| `any[]` (array of type T) | varies | `Array { element_type, values }` | `List<T_arrow>` | `list<T_iceberg>` | Element type resolved from OID; nested arrays supported recursively |
| PostGIS `geometry` / `geography` | ext | `Bytes(Vec<u8>)` | `Binary` | `binary` | EWKB (WKB with the SRID): the hex text pgoutput sends, decoded to bytes (M5 D-M5.10) |
| Composite / user-defined | varies | `Text(String)` | `Utf8` | `string` | Serialized as `(f1,f2,...)` PG text; ⚠ consider `Bytes` for non-UTF data |

### PostgreSQL-Specific Decision Notes

**Numeric precision cap.** Iceberg `decimal` supports a maximum of 38 significant digits.
PostgreSQL `numeric` is unconstrained. Mapping rule (M5 D-M5.9, Q-M5-8):
- If `P ≤ 38`: map to `Decimal128(P, S)` as-is.
- A negative scale (PostgreSQL 15+, `numeric(P,-S)`) widens to `Decimal128(P+|S|, 0)`, since
  Delta and Iceberg require scale ≥ 0. A scale above the precision (`numeric(2,4)`) maps to
  `Decimal128(S, S)`.
- If `P > 38`: under `numeric_overflow_action: string`, store as `Text(String)` → `Utf8` →
  `string`, with a warning at schema resolution; under `error`, the table halts at resolution.
- If precision is unspecified (`numeric` without args): under `string`, text as above; under
  `error`, `Decimal128(38, 18)`, and a value that doesn't fit halts the table
  (`NUMERIC_OVERFLOW`). V-079 warns about this at resolution.
- `NaN` and `±Infinity` have no decimal form: a column holding one halts its table
  (`SCHEMA_MISMATCH`); `column_type_overrides: string` keeps them as text.

**TOAST columns.** When a large column (`text`, `bytea`, `jsonb`) is unchanged in an `UPDATE`
event, pgoutput emits an "unchanged TOAST" sentinel instead of the value. The pipeline must
carry forward the last known value from the previous event for that column, or issue a
`SELECT` for the current value via the control connection. The fallback strategy (carry-forward
vs re-query) must be a pipeline config option because re-query has latency cost.

**Array element type resolution.** PG array OIDs follow the pattern: the array OID for a
base type is `base_OID + 1` in most cases, but canonical resolution requires querying
`pg_type.typelem`. The decode layer must maintain a local `OID → base OID` cache, populated
from the Relation messages and supplemented by a startup `pg_type` query.

---

## MySQL Type Mapping

Column type information arrives via the **TABLE_MAP_EVENT** in the MySQL binlog. The
`mysql_async` binlog stream (`mysql_common` row decoding; it replaced `mysql-binlog-connector-rust`,
see `prototypes/source-capability/`) exposes the column type code and optional metadata.
`ENUM` and `SET` member lists, column signedness, and `TINYINT(1)` display widths require
supplementary schema data from `information_schema` — this is the primary reason
`schema_evolution.method: query` is the default for MySQL.

As built in M7a (`M7a-mysql-source.md` Task 7): the decode plan comes from the catalog column
(`DATA_TYPE`, `COLUMN_TYPE`, charset, precision, scale, fsp), and one decoder reads a value from
the binlog and from a snapshot chunk alike, so the two agree (Task 15 checks every type both
ways). The same tables hold for MariaDB, with its own types in §MariaDB types below. The decode
traps measured on MySQL 8.4, MariaDB 11.8 and 10.11 are listed in §Decode traps.

### Integer Types

MySQL integers exist in both signed and unsigned variants. Iceberg has no unsigned integer
types. The mapping policy is **widening without loss**: each unsigned integer is stored in
the next larger signed Iceberg type, except `UNSIGNED BIGINT` which requires `decimal(20, 0)`.

| MySQL Type | Signed range | ColumnValue | Arrow DataType | Iceberg Type | Notes |
|-----------|-------------|------------|--------------|-----------|-------|
| `TINYINT` (signed) | −128..127 | `Int16(i16)` | `Int8` | `int` | Iceberg `int` is 32-bit; Int8 Arrow type still maps to `int` |
| `TINYINT(1)` (signed) | −128..127 | `Bool(bool)` | `Boolean` | `boolean` | ⚠ Requires `information_schema` to distinguish from plain TINYINT; see note |
| `TINYINT UNSIGNED` | 0..255 | `Int16(i16)` | `Int16` | `int` | Widened |
| `SMALLINT` (signed) | −32768..32767 | `Int16(i16)` | `Int16` | `int` | |
| `SMALLINT UNSIGNED` | 0..65535 | `Int32(i32)` | `Int32` | `int` | Widened |
| `MEDIUMINT` (signed) | −8M..8M | `Int32(i32)` | `Int32` | `int` | |
| `MEDIUMINT UNSIGNED` | 0..16M | `Int32(i32)` | `Int32` | `int` | Fits in i32 |
| `INT` / `INTEGER` (signed) | −2B..2B | `Int32(i32)` | `Int32` | `int` | |
| `INT UNSIGNED` | 0..4B | `Int64(i64)` | `Int64` | `long` | Widened |
| `BIGINT` (signed) | −2⁶³..2⁶³−1 | `Int64(i64)` | `Int64` | `long` | |
| `BIGINT UNSIGNED` | 0..2⁶⁴−1 | `UInt64(u64)` | `Decimal128(20, 0)` | `decimal(20, 0)` | ⚠ No signed 64-bit type can hold the full range; must use decimal |

**`TINYINT(1)` detection.** MySQL 8.0+ removes display width from the binlog TABLE_MAP_EVENT.
The boolean mapping (`TINYINT(1)` → `Bool`) requires a supplementary
`SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE ...` query during schema resolution.
A config toggle `source.mysql.tinyint1_as_bool: true` (default `true`) should control this.
When disabled, `TINYINT(1)` maps as `TINYINT SIGNED` → `Int16`.

### Floating Point and Decimal Types

| MySQL Type | ColumnValue | Arrow DataType | Iceberg Type | Notes |
|-----------|------------|--------------|-----------|-------|
| `FLOAT` | `Float32(f32)` | `Float32` | `float` | Single precision |
| `DOUBLE` / `DOUBLE PRECISION` / `REAL` | `Float64(f64)` | `Float64` | `double` | |
| `DECIMAL(P,S)` / `NUMERIC(P,S)` | `Numeric(Decimal)` | `Decimal128(P, S)` | `decimal(P, S)` | MySQL max P=65; cap at 38, fall back to `string` if exceeded |

### String Types

| MySQL Type | ColumnValue | Arrow DataType | Iceberg Type | Notes |
|-----------|------------|--------------|-----------|-------|
| `CHAR(n)` | `Text(String)` | `Utf8` | `string` | Right-padded spaces stripped |
| `VARCHAR(n)` | `Text(String)` | `Utf8` | `string` | |
| `TINYTEXT` | `Text(String)` | `Utf8` | `string` | Max 255 bytes |
| `TEXT` | `Text(String)` | `Utf8` | `string` | Max 65,535 bytes |
| `MEDIUMTEXT` | `Text(String)` | `Utf8` | `string` | Max 16 MiB |
| `LONGTEXT` | `Text(String)` | `Utf8` | `string` | Max 4 GiB at the server, but a replicated value is at most 1 GiB (`max_allowed_packet`); batches roll over instead of `LargeUtf8` (see Arrow widths at Hop 2) |

**Charsets (Q-M7a-2).** Text columns in the UTF-8 family (`utf8mb4`, `utf8mb3`, `ascii`) and
`latin1` are read; `latin1` is MySQL's cp1252 (its table equals the server's `CONVERT` for bytes
1…255, measured), so `0x80` is `€`. A column of charset `binary` reads as bytes. A column of any
other charset halts the table at resolution, naming the column (remedy: convert the column, or
override it to `binary`). The binlog carries a text value's raw bytes in the column's charset;
a chunk reads it converted to UTF-8 (`SET NAMES utf8mb4`).

### Binary Types

| MySQL Type | ColumnValue | Arrow DataType | Iceberg Type | Notes |
|-----------|------------|--------------|-----------|-------|
| `BINARY(n)` | `Bytes(Vec<u8>)` | `Binary` | `fixed(n)` | Right-padded with `\0`. The binlog strips the trailing zeros; the decoder pads back to `n` |
| `VARBINARY(n)` | `Bytes(Vec<u8>)` | `Binary` | `binary` | |
| `TINYBLOB` | `Bytes(Vec<u8>)` | `Binary` | `binary` | Max 255 bytes |
| `BLOB` | `Bytes(Vec<u8>)` | `Binary` | `binary` | |
| `MEDIUMBLOB` | `Bytes(Vec<u8>)` | `Binary` | `binary` | |
| `LONGBLOB` | `Bytes(Vec<u8>)` | `Binary` | `binary` | Max 4 GiB |

### Date and Time Types

| MySQL Type | ColumnValue | Arrow DataType | Iceberg Type | Notes |
|-----------|------------|--------------|-----------|-------|
| `DATE` | `Date(i32)` | `Date32` | `date` | `0000-00-00` → NULL; zero-in-part / invalid dates halt the table (see Date/time edge values) |
| `TIME[(fsp)]` | `Time(i64)` | `Time64(Microsecond)` | `time` | `fsp` 0–6; an elapsed time, −838:59:59…838:59:59, as signed microseconds (see Date/time edge values) |
| `DATETIME[(fsp)]` | `Timestamp { value, with_tz: false }` | `Timestamp(Microsecond, None)` | `timestamp` | No timezone; MySQL stores as-is |
| `TIMESTAMP[(fsp)]` | `Timestamp { value, with_tz: true }` | `Timestamp(Microsecond, Some("UTC"))` | `timestamptz` | MySQL converts to UTC on write; returned as UTC |
| `YEAR` | `Int32(i32)` | `Int32` | `int` | 4-digit year integer (1901..2155); 0000 is also valid (the binlog's `1900`, see §Decode traps) |

### Structured and Special Types

| MySQL Type | ColumnValue | Arrow DataType | Iceberg Type | Notes |
|-----------|------------|--------------|-----------|-------|
| `JSON` | `Json(serde_json::Value)` | `Utf8` | `string` | MySQL's binary JSON decoded to value, serialized as string. A partial update (`binlog_row_value_options = PARTIAL_JSON`) is applied to the before image, so the after image is the whole document (Q-M7a-3) |
| `ENUM('a','b',...)` | `Text(String)` | `Utf8` | `string` | Binlog TABLE_MAP carries member list; decode integer index to label |
| `SET('a','b',...)` | `Array { element_type: TextType, values }` | `List<Utf8>` | `list<string>` | Binlog carries bitmask; decode to list of active member labels |
| `BIT(N)` | `Bytes(Vec<u8>)` | `Binary` | `fixed(⌈N/8⌉)` | MSB-first packed bits; N ∈ 1..64 |
| `GEOMETRY` | `Bytes(Vec<u8>)` | `Binary` | `binary` | MySQL internal form: SRID (4 bytes LE) + WKB, as stored (Q-M7a-7) |
| `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION` | `Bytes(Vec<u8>)` | `Binary` | `binary` | MySQL internal form: SRID (4 bytes LE) + WKB, as stored (Q-M7a-7) |

### MariaDB types (Q-M7a-4)

MariaDB is read through the MySQL path (D-V1.5). Its own types:

| MariaDB Type | ColumnValue | Arrow DataType | Iceberg Type | Notes |
|-----------|------------|--------------|-----------|-------|
| `UUID` (10.7+) | `Uuid(Uuid)` | `FixedSizeBinary(16)` | `uuid` | The binlog carries the 16 bytes in natural order, trailing zeros stripped (padded back); a chunk reads the text |
| `INET4` (10.10+) | `Text(String)` | `Utf8` | `string` | Dotted quad, as MariaDB prints it |
| `INET6` | `Text(String)` | `Utf8` | `string` | MariaDB's text, which follows MySQL's `ipv6_to_str`, not RFC 5952: the first longest zero run is compressed even when it is one group, and an IPv4 tail is dotted only after a run of six zero groups or five and `ffff` (ported; 21 fixed and 300 random addresses match 11.8). Trailing zeros stripped in the binlog, padded back |
| `VECTOR(n)` (11.7+) | `Bytes(Vec<u8>)` | `Binary` | `binary` | n float32 values, little-endian, as stored |
| `JSON` | `Text(String)` | `Utf8` | `string` | MariaDB's `JSON` is `LONGTEXT` with a check constraint: it plans as text |

A system-versioned table (`WITH SYSTEM VERSIONING`) halts when named and is skipped with a warning
when a glob matched it: its history rows aren't in the binlog's row events.

### Decode traps (measured in M7a planning, MySQL 8.4, MariaDB 11.8 and 10.11)

`mysql_common` 0.37.3, which `mysql_async` 0.37.1 decodes rows with, gets these wrong or leaves
them to the caller; the decoder corrects each:

- A signed `MEDIUMINT` arrives without its sign (−8388608 reads as 8388608): sign-extended from
  24 bits.
- `YEAR` 0000 arrives as the text `1900` (`mysql_common` adds 1900 to the stored byte): read as 0.
- `BINARY(n)` and MariaDB's `UUID`, `INET4`, `INET6` arrive with their trailing `0x00` bytes
  stripped: padded back to the declared length.
- A `TIMESTAMP` arrives as UTC epoch text (`seconds[.micros]`, `0` for the zero value); a chunk
  reads it in the session's zone, pinned to `+00:00`.
- `ENUM` arrives as its member index (0 is the empty string of an invalid value) and `SET` as a
  bitmap; the members come from the catalog's `COLUMN_TYPE`.
- MySQL drops the display width from `COLUMN_TYPE` (`smallint unsigned`), MariaDB keeps it
  (`smallint(5) unsigned`): plans read `DATA_TYPE` and the `unsigned` suffix only. `TINYINT(1)`
  is detected from `COLUMN_TYPE` on both.
- MariaDB's compressed events (`log_bin_compress`) read as nothing: the source decompresses them
  itself (Q-M7a-5).

---

## Date/time edge values (Q-M5-1, Q-M7-1 — decided 2026-09-26)

**PostgreSQL — clamp.** `infinity` / `-infinity` and values outside the Arrow range clamp to the
Arrow maximum/minimum of the column's Arrow type: `Date32` → `i32::MIN` / `i32::MAX` days;
`Timestamp(Microsecond, _)` → `i64::MIN` / `i64::MAX` µs.

| PostgreSQL value | Written as |
|---|---|
| `date` / `timestamp` / `timestamptz` `-infinity` | Arrow minimum |
| `date` / `timestamp` / `timestamptz` `infinity` | Arrow maximum |
| `timestamp[tz]` beyond the i64-µs range (294247–294276 AD) | Arrow maximum |

The clamped values are valid Arrow values, and Hop 2 carries them unchanged.

**The source doesn't clamp a key (Q-M5-18, decided 2026-10-02).** A clamped timestamp equals the
value of `infinity`, so two key values at or past the last i64 microsecond
(`294247-01-10 04:00:54.775807`) would become one identifier, and a snapshot cursor there would
read as `infinity` and end the scan. When an identifier column's value clamps, the source halts
the table (`SCHEMA_MISMATCH`), in the stream and in the snapshot. At the source, `±infinity` keys
rows as usual (the Delta sink halts them, below); other columns still clamp.

**Delta sink — clamp again to the Delta range (Q-M4-2, decided 2026-09-30).** The Delta protocol
covers 0001-01-01 … 9999-12-31 23:59:59.999999. delta-rs 1.0 panics writing a `Date32` of
`i32::MIN` (in its statistics), and readers fail beyond the range (DuckDB: "Date out of range in
timestamp conversion"). So Hop 3b clamps every `date`, `timestamp` and `timestamp_ntz` cell to
that range: PostgreSQL `±infinity` lands on `0001-01-01` / `9999-12-31` (and
`… 23:59:59.999999` for timestamps). A `timestamp_ntz` stored as `string` is not clamped; its
text form covers all of `i64`. The M4 round trip (Task 13) reads the bounds back through delta-rs
and DuckDB `delta_scan`.

**The Delta sink doesn't clamp a key either (Q-M5-19, decided 2026-10-02).** Clamped, two keys
outside the Delta range (two BC dates, two from 10000 AD, or `infinity` and
`9999-12-31 23:59:59.999999`) would become one in the MERGE. Hop 3b checks each identifier column
first: a cell outside the range is a `Permanent` sink error, and the table halts. So on Delta, a
`date` or `timestamp` key holding `±infinity` halts its table (unless a `timestamp_ntz` is stored
as `string`, whose text keeps every key distinct); a column that isn't a key clamps.

**MySQL / MariaDB — NULL for "no date", halt for invalid dates.** Measured 2026-09-26: MySQL 8.4's
default `sql_mode` rejects all of the values below, but any session can relax it
(`sql_mode=''`); **MariaDB 11.8's default `sql_mode` accepts zero dates and zero-in-part dates**;
`ALLOW_INVALID_DATES` stores days like `2024-02-31` on both. The binlog carries what was stored.

| MySQL/MariaDB value | Written as |
|---|---|
| All-zero `DATE` `0000-00-00`, `DATETIME` / `TIMESTAMP` `0000-00-00 00:00:00` | **NULL**. It is the server's "no date" sentinel and carries no information. Non-key columns are always nullable in the sink (Multi_Sink §6). In an **identifier (key) column**, NULL is impossible → halt as below |
| Zero month or day (`2024-00-15`, `2024-05-00 10:00:00`; accepted without `NO_ZERO_IN_DATE`) | **Halt the table** `INVALID_DATE_VALUE` |
| Impossible day of month (`2024-02-31`; `ALLOW_INVALID_DATES`) | **Halt the table** `INVALID_DATE_VALUE` |

`INVALID_DATE_VALUE` halts only that table (other tables continue). The message names the table,
column, raw value and binlog position, and gives the remedy: set
`tables.column_type_overrides: {<column>: string}`, which replicates the server's raw text
(`2024-00-15`), then resume or re-snapshot the table; or correct the source rows. A partial date
such as `1980-00-00` usually means "year known, month/day unknown", so no silent conversion
(clamp or NULL) is applied.

**`time` — signed microseconds (Q-M3-3, decided 2026-09-29).** `ColumnValue::Time(i64)` holds
signed microseconds of elapsed time, so both engines' full ranges fit without clamping: PostgreSQL
`time` is `0…86 400 000 000` (`24:00:00` included), MySQL/MariaDB `TIME` is an interval of
−838:59:59…838:59:59. Arrow `Time64(Microsecond)` holds any `i64`. Delta has no `time` type: Hop 3b
writes `time_text`'s `[-]HH:MM:SS.ffffff` (`24:00:00.000000`, `838:59:59.000000`,
`-01:30:00.500000`), which keeps out-of-day values.

## Unsupported Type Policy

Any column type encountered that is not in the tables above follows this priority chain:

```
1. If a per-column override is configured (tables.column_type_overrides):
      → apply the override mapping
2. If the type is a PG array of an unsupported element type:
      → store as Text(String) → Utf8 → Iceberg string
         (PG text representation of the array, e.g. `{a,b,c}`)
3. If the type's wire encoding is textual (most PG types support text output):
      → Text(String) → Utf8 → Iceberg string
         log WARN: "column <name> type <type> has no native mapping; stored as string"
4. If the type's wire encoding is binary-only with no text fallback:
      → Bytes(Vec<u8>) → Binary → Iceberg binary
         log WARN: "column <name> type <type> stored as raw bytes"
5. If neither is possible (type decode error):
      → halt the column (treat as NULL for all events); log ERROR
         continue processing other columns in the table
```

**Override conversions (Q-M5-12, 2026-10-01).** Step 1 is applied by the source decoder at Hop 1,
since Hop 2 converts nothing (D-M3.6). An override equal to the column's mapped type changes
nothing. `string` keeps the source's text, and `decimal(P,S)` on a numeric/decimal column (or
`list<decimal(P,S)>` on an array of them) decodes as that decimal, halting `NUMERIC_OVERFLOW` per
value that doesn't fit. Otherwise the override must be one of the lossless conversions in
`data-avalanche-core` (`conversion`, `ColumnValue::convert`), which keep every value of the source
type:

| From | To |
|---|---|
| `int16` | `int32`, `int64`, `float64`, `decimal(P,S)` with `P − S ≥ 5` |
| `int32` | `int64`, `float64`, `decimal(P,S)` with `P − S ≥ 10` |
| `int64` | `decimal(P,S)` with `P − S ≥ 19` |
| `float32` | `float64`, through the shortest decimal text (`0.1` stays `0.1`) |
| `timestamp_ntz` | `timestamp_tz`: the wall clock read as UTC (as `timestamp_ntz_as: timestamp`) |
| `timestamp_tz` | `timestamp_ntz`: the UTC wall clock |
| `date` | `timestamp_ntz`, `timestamp_tz`: midnight; `±infinity` stays infinite; a date past the i64-µs range (294247 AD on) clamps to the maximum, as a timestamp does (Q-M5-1) |
| `list<T>` | `list<U>` when `T → U` is one of the above |

Any other override halts the table at resolution (`SCHEMA_MISMATCH`). That covers narrowing, a
float to a decimal, a decimal to a float, `int64 → float64`, `timestamp → date`, and text parsed as
`uuid` or `json`.

This policy ensures no data is silently lost. All fallbacks are logged at `WARN` or above so
operators know which columns require attention.

---

## Logical type tags (sink-neutral, Hop 2 → Hop 3 boundary)

The accumulator's Arrow field carries `data-avalanche.logical = <tag>` in field metadata whenever the
Arrow type does not determine the intended type on its own. The same vocabulary is the grammar of
`tables.column_type_overrides` (config §9.3, V-078/V-087):

`bool` · `int16` · `int32` · `int64` · `float32` · `float64` · `decimal(P,S)` · `string` · `binary` ·
`date` · `time` · `timestamp_tz` · `timestamp_ntz` · `uuid` · `json` · `list<T>`

Tags actually attached by Hop 2: `uuid` (FixedSizeBinary(16)), `time`, `json` (Utf8), `timestamp_tz` /
`timestamp_ntz` (explicit, because Iceberg `timestamp` = *without* tz while Delta `timestamp` = *with*
tz), `uint64` provenance on `Decimal128(20,0)` (informational), `enum` / `set` provenance on Utf8 /
List<Utf8> (informational; attached once the MySQL decoder lands, M7).

**Arrow widths at Hop 2 (D-M3.5, `doc/v1.0/M3-core-data-path.md`).** Every byte column is `Binary` and
every text column `Utf8`, never the `Large*` types; `FixedSizeBinary(16)` is used only for `uuid`.
A value is at most 1 GiB (the PostgreSQL and MySQL limits), and the accumulator rolls a batch over
before its rows reach 512 MiB, so a column stays under the `i32` offsets. Fixed-width source types
(`BINARY(n)`, `bit(n)`, `BIT(N)`) are `Binary` in Arrow; the Iceberg `fixed(n)` in the tables above is
chosen from the source type at Hop 3a (v2).

## Hop 3a: Arrow → Iceberg Type Mapping (via iceberg-rust)

`iceberg-rust` handles Arrow → Iceberg type conversion automatically for standard types.
Non-obvious mappings that need explicit annotation in the `SchemaBuilder`:

| Arrow DataType | Iceberg Type | Annotation required? |
|---------------|-------------|---------------------|
| `Boolean` | `boolean` | No |
| `Int8`, `Int16`, `Int32` | `int` | No |
| `Int64` | `long` | No |
| `Float32` | `float` | No |
| `Float64` | `double` | No |
| `Decimal128(P, S)` | `decimal(P, S)` | No |
| `Utf8`, `LargeUtf8` | `string` | No |
| `Binary`, `LargeBinary` | `binary` | No |
| `Date32` | `date` | No |
| `Time64(Microsecond)` | `time` | No |
| `Timestamp(Microsecond, None)` | `timestamp` | No |
| `Timestamp(Microsecond, Some("UTC"))` | `timestamptz` | No |
| `FixedSizeBinary(16)` | `uuid` | **Yes** — iceberg-rust needs a field-level metadata hint `{"iceberg.type":"uuid"}` or explicit `IcebergType::Uuid` in the schema builder call |
| `FixedSizeBinary(n)` where n ≠ 16 | `fixed(n)` | **Yes** — same mechanism; distinguish from uuid by absence of the hint |
| `List<T>` | `list<T>` | No (element type propagated automatically) |
| `Struct(fields)` | `struct(fields)` | No |
| `UInt8`, `UInt16`, `UInt32`, `UInt64` | **not directly supported** | Always pre-convert to signed or `Decimal128` before building the Arrow schema; never pass unsigned Arrow types to iceberg-rust |
| `Int8` (from PG `"char"`) | `int` | No — iceberg `int` is 32-bit, Int8 widens automatically |

**Capability gate + fallback (🧪 DA-TYPE-5, `CDC_Design_Gap_Analysis_v1.md` §24.5).** The
`FixedSizeBinary(16) → uuid` mapping is the one entry that needs an explicit annotation; verify the
field-level hint mechanism (`{"iceberg.type":"uuid"}` / `IcebergType::Uuid`) exists in the pinned
iceberg-rust version (fold into the `prototypes/iceberg-capability/` probe). **If the annotation is
unavailable**, fall back to `fixed(16)` (raw bytes, data intact, only the `uuid` logical type lost) or
canonical `string` (text uuid) — both lossless of data; the impact is cosmetic.

## Hop 3b: Arrow → Delta Lake Type Mapping (via delta-rs 1.0)

Delta's type system has no `uuid`, `time`, `fixed(n)` or unsigned integers; the Delta sink converts
those columns inside its own Hop 3 (the accumulator is unchanged).

| Arrow DataType (+ tag) | Delta type | Conversion in the sink? |
|---------------|-------------|---------------------|
| `Boolean` | `boolean` | No |
| `Int8` | `byte` | No |
| `Int16` | `short` | No |
| `Int32` | `integer` | No |
| `Int64` | `long` | No |
| `Float32` / `Float64` | `float` / `double` | No |
| `Decimal128(P, S)`, P ≤ 38 (incl. `uint64` → `decimal(20,0)`) | `decimal(P, S)` | No |
| `Utf8` (incl. `json`, `enum`, overflowed `numeric`) | `string` | No (Variant for `json` is a later option) |
| `Binary` | `binary` | No |
| `Date32` | `date` | No |
| `Time64(Microsecond)` (`time`) | `string` `HH:MM:SS.ffffff` | **Yes** — D-MS.8; override to `int64` for µs-since-midnight |
| `Timestamp(Microsecond, Some("UTC"))` (`timestamp_tz`) | `timestamp` | No |
| `Timestamp(Microsecond, None)` (`timestamp_ntz`) | `timestamp_ntz` (table feature `timestampNtz`; default) — or per `sink.delta.timestamp_ntz_as`: `timestamp` (wall clock as UTC instant) / `string` (`YYYY-MM-DD HH:MM:SS.ffffff`, any `i64`) | Only for `timestamp` / `string` (DA-MS-8) |
| `FixedSizeBinary(16)` (`uuid`) | `string` (canonical 36-char, lowercase) | **Yes** |
| `FixedSizeBinary(n)`, n ≠ 16 | `binary` | **Yes** (cast) |
| `List<T>` (incl. `set` → `list<string>`) | `array<T>` | No |
| `Struct(fields)` | `struct<…>` | No |
| unsigned Arrow types | — | Never reach Hop 3 (pre-converted in Hop 2, same as 3a) |

**Verified 2026-09-26 (probe P10, `prototypes/delta-capability/`):** every row above round-trips
exactly through the sink's append and MERGE paths and is read back identically by delta-rs and by
DuckDB's `delta_scan` (delta-kernel). **Interop note:** a `timestamp_ntz` column upgrades the table to
reader v3 / writer v7 (`timestampNtz` table feature); readers without table-feature support cannot
open it (gap DA-MS-8). **Decided (D-MS.16):** keep `timestamp_ntz` by default; `sink.delta.timestamp_ntz_as:
timestamp | string` is the explicit escape hatch for legacy-reader estates (config V-114).

**Decided for the v1 sink (M4, `doc/v1.0/M4-delta-sink.md` D-M4.1–D-M4.3, 2026-09-30):**
- Every column the sink creates carries its logical type in the Delta column metadata
  (`data-avalanche.type`), plus the Hop 2 tag. Reading a table's schema back therefore gives the Hop 2
  field exactly, although a Delta `string` may hold a uuid, a time or a `timestamp_ntz`.
- The conversion follows the table's column type, not the current `timestamp_ntz_as`: an existing
  column keeps its representation.
- Date and timestamp cells are clamped to the Delta range (§Date/time edge values, Q-M4-2).
- A negative decimal scale (`numeric(p,-s)`) is refused at Hop 3b: Delta requires scale ≥ 0. M5's
  Hop 1 widens such a column to scale 0 so it never reaches the sink.
- Hop 2 produces `FixedSizeBinary` only for uuid and no `Struct` or `Int8` (M3 D-M3.5), so those
  rows of the table above don't arise in v1.

---

## Hop 3c: Arrow → files (JSON, CBOR, Avro, Parquet, CSV) (DA-SINK-19)

`data-avalanche-codec` turns a table's change log into the bytes of one file. It is not a sink's
Hop 3: it reads the Hop 2 Arrow batches (and their logical tags, D-M19d.9) and writes the **row
envelope** in one of six encodings: `jsonl` (JSON lines), `jsona` (one JSON array), `cbor` (a CBOR
sequence, RFC 8742), `avro` (an object container file), `parquet` (zstd) and `csv` (RFC 4180, with
a header). The text formats choose a representation per logical type; Parquet and Avro keep the
Arrow types, except `time` (both) and `uuid` (Parquet), written as text from 1.3.0 (D-M19e.1).

**The row envelope (D-M19d.2)** is the Delta changelog table's row, so a reader learns one shape
for every sink. Its columns, in order:
- the table's **source columns**, all nullable;
- the **lineage columns** `_op`, `_ts`, `_lsn`, `_seq`, `_source_db`, `_pipeline`;
- `__data_avalanche_before`, a nullable struct of the source columns: the before-image;
- `__data_avalanche_unchanged`, a nullable list of the names of the columns the source didn't
  send (a TOAST value PostgreSQL left out). Such a column is NULL in its source column; the list
  is NULL when no column is unchanged.

A **delete** has its key in the source columns and the image the source sent in the before-image.
A **truncate** has `_op` `T` and NULL source columns.

| Logical type | JSON (CSV: the same text, unquoted; a `json` cell keeps its JSON text) | CBOR (RFC 8949) | Avro | Parquet |
|--------------|-------------------------------------|-----------------|------|---------|
| `bool` | `true` / `false` | boolean | `boolean` | `BOOLEAN` |
| `int16` | number | integer | `int` (Avro has no 16-bit integer) | `INT(16)` |
| `int32` | number | integer | `int` | `INT32` |
| `int64` | number | integer | `long` | `INT64` |
| `uint64` (`decimal(20,0)`, tag `uint64`) | string (`"18446744073709551615"`) | integer, up to `u64::MAX` | `bytes`, logical `decimal(20,0)` | `DECIMAL(20,0)` |
| `float32` / `float64` | number, shortest round-trip form; NaN, `+∞`, `−∞` are the strings `"NaN"`, `"Infinity"`, `"-Infinity"` | float (a `float32` widens to a double), NaN and the infinities native | `float` / `double` | `FLOAT` / `DOUBLE` |
| `decimal(p,s)` | string with `s` fraction digits (`"-12.30"`) | tag 4 over `[-s, mantissa]`; the mantissa is an integer, or a bignum (tag 2 or 3) past CBOR's 65-bit integers | `bytes`, logical `decimal(p,s)` | `DECIMAL(p,s)` |
| `string` | string | text | `string` | `STRING` |
| `json` | the value itself, embedded as Hop 1 parsed it (compact) | text (as Hop 1 wrote it) | a plain `string`, with no Avro logical type (the tag stays in the field's metadata) | `JSON` |
| `binary` | standard base64 string | byte string | `bytes` | `BINARY` |
| `uuid` | hyphenated lowercase string | tag 37 over 16 bytes | `string`, logical `uuid` | `STRING`, the hyphenated text (D-M19e.1: Spark refuses `UUID`) |
| `date` | `"2023-12-08"` | tag 1004 over the same text | `int`, logical `date` | `DATE` |
| `time` | `"[-]HH:MM:SS.ffffff"` | the same text, untagged | `string`, the same text (D-M19e.1) | `STRING`, the same text (D-M19e.1) |
| `timestamp_tz` | `"2023-12-08T01:46:40.123456Z"` | tag 0 over the same text | `long`, logical `timestamp-micros` | `TIMESTAMP(µs, UTC)` |
| `timestamp_ntz` | `"2023-12-08T01:46:40.123456"` | the same text, untagged | `long`, logical `local-timestamp-micros` | `TIMESTAMP(µs)`, not adjusted to UTC |
| `list<T>` | array of `T`'s forms | array | `array` of nullable `T` | `LIST` |
| NULL | `null` (CSV: an empty cell) | null | the union's `null` | a null |
| unchanged column | `null`, and its name in `__data_avalanche_unchanged` | the same | the same | the same |

- **JSON.** Object keys follow the row schema's order. A number JSON readers would parse as a
  double (`uint64`, a decimal) is a string, so no digit is lost. A `json` value is embedded as it
  is: Hop 1 parses it into a `serde_json::Value`, so it reaches the codec compact, with its keys
  sorted and a duplicate key keeping its last value (not the source's order or duplicates), and it
  spans one line of a JSON-lines file. The codec's minifier, which drops the whitespace outside
  strings, is a defence only. The before-image is an object.
- **CSV.** A cell holds its value's JSON text with a JSON string's quotes and escapes removed: a
  `string` is written as it is, and a list, the before-image and the unchanged list are JSON text.
  A `json` cell is the exception: it keeps its JSON text whole, quotes included, so the jsonb
  `"123"` and the jsonb `123` stay apart and the cell always parses back as the exact value.
  The header is the row schema's column names.
- **CBOR.** The file is a sequence of maps, one per event, with text keys in the row schema's
  order. Tag numbers: 0 (date/time string), 2 and 3 (bignums), 4 (decimal fraction), 37 (UUID) and
  1004 (full-date string).
- **Parquet and Avro** keep Arrow's types (D-M19d.5), with two exceptions from 1.3.0 (D-M19e.1,
  after probe O3): a `time` column, at any depth, is written as its text in both, since MySQL's
  `time` runs past a day and no reader's time type holds it (Spark refuses any `time` by default);
  and a `uuid` column is written as its hyphenated text in Parquet, since Spark 4.3 refuses a file
  with Parquet's `UUID` type. Each such field keeps its logical tag in its metadata. `json` columns
  carry Arrow's canonical `arrow.json` extension type (Parquet's `JSON`), and Avro's `uuid` keeps
  `arrow.uuid` (`{"type":"string","logicalType":"uuid"}`), which every reader O3 tried reads.
  Avro is uncompressed; the object-store sink compresses only the text encodings (D-M19e.6).
- **Avro names** (D-M19d.6): every field name, at any depth, must match `[A-Za-z_][A-Za-z0-9_]*`.
  Otherwise `encode` fails with `CodecError::Writer` naming the column, because arrow-avro would
  replace every other character with `_`, and `a b` and `a_b` would collide. Parquet, JSON, CBOR and
  CSV carry any name, so such a table can choose another encoding.

**Edge values.**
- The text forms (`date_text`, `time_text`, `timestamp_text`) cover every `i64` of days and
  microseconds. A year past 9999 or before 0 keeps all its digits, with `-` when negative:
  `294247-01-10T04:00:54.775807Z`, `-5877641-06-23`. `time` reaches MySQL's ±838 hours.
- CBOR's tags 0 and 1004 apply only for years 0–9999, the range of RFC 3339. Outside it the same
  text goes untagged.
- NaN and the infinities are strings in JSON and CSV (Jackson's and Debezium's convention, and
  lossless: a reader with a schema parses them back), and native floats in CBOR, Avro and Parquet.
- An empty log gives a valid empty file: no bytes for JSON lines and CBOR, `[]` for a JSON array,
  and the header alone for CSV, Avro and Parquet.
- **A reader caveat.** MySQL's `time` beyond 24 hours or negative, and PostgreSQL's clamped
  `±infinity` dates and timestamps (`i32` days, `i64` microseconds), are written raw into Avro's
  and Parquet's time, date and timestamp types. Those types are defined for times of day and
  ordinary dates, so a reader that converts them (Java's `LocalTime`, pandas nanoseconds, Spark)
  may reject or overflow. The Delta sink clamps or halts instead. **Probe O3 (2026-12-18):** a
  `time` beyond a day is refused by DuckDB 2.0.1 and Spark 4.3.0 in both formats; the clamped
  infinities read without an error, as the extreme dates and times. M19e writes `time` as text in
  both formats and `uuid` as text in Parquet (D-M19e.1). DuckDB's `avro` extension still refuses
  `local-timestamp-micros`: the docs send such tables to Parquet or Spark
  (`prototypes/stream-capability/README.md`, O3).

**What is lossy.**
- CSV can't tell a NULL from an empty string: both are an empty cell. (Its `json` cell is
  lossless: it keeps the value's JSON text.)
- In JSON and JSON arrays, a jsonb `null` (a non-NULL SQL value) is embedded as `null`, so it
  reads like a SQL NULL. CSV and CBOR keep them apart.
- Avro widens `int16` to `int`, and reads a `UTC` time zone back as `+00:00`.
- Hop 2 tags only top-level columns, so the elements of a `list<json>` are strings (quoted text in
  JSON, text in CBOR), not embedded values.
- A `float32` is written as the double of the same value in CBOR, and its JSON number is the
  shortest form of the `f32`.

### The Debezium envelope (M20b, 1.4.0; DA-SINK-17, DA-SINK-19)

The `debezium` envelope (`before` / `after` / `source` / `op` / `ts_ms`, for Flink, the JDBC sink,
ClickHouse and Materialize) is the same codec's second envelope, in JSON (`debezium_json`) and in
Avro (`debezium_avro`, Confluent framing). Its types follow Debezium 3.8's defaults
(`decimal.handling.mode=precise`, `binary.handling.mode=bytes`, the micro time types), where our
log's Arrow type and logical tag say what the column is. The statements about types, values,
placeholders, key changes and headers were measured 2026-12-23 (probe K7,
`prototypes/stream-capability/README.md`) against Debezium 3.8.0.Final's real output. Three kinds
of statement are not measurements, and are labelled where they occur: **decisions** of ours
(D-M20b.5 to .8, Q-M20b-1's per-source facts, the truncate message: Debezium skips truncates by
default, so K7 has none), **assumptions** (the MariaDB `source` schema, which no golden checks) and
**plan-stated facts** (D-M20b.4's "Debezium's own remedy is `REPLICA IDENTITY FULL`"). The golden files (`crates/data-avalanche-codec/tests/golden/debezium/`) are
asserted by `crates/data-avalanche-codec/tests/debezium_golden.rs`; the golden's per-directory
READMEs list the captured values.

**The Debezium column.** A semantic type has Connect version 1 (JSON `"version": 1`, Avro
`connect.version`) and its name (`name`, Avro `connect.name`). An optional column is a JSON schema
`"optional": true` and an Avro union `["null", T]` with default `null`.

| Logical type (Arrow) | Connect type and semantic name | JSON value | Avro | Protobuf (M20e) |
|---|---|---|---|---|
| `bool` | `boolean` | `true` / `false` | `boolean` | `bool` |
| `int16` | `int16` | number | `int`, with `connect.type: int16` | `int32`, with `connect.type: int16` |
| `int32` | `int32` | number | `int` | `int32` |
| `int64` | `int64` | number | `long` | `int64` |
| `float32` / `float64` | `float32` / `float64` | shortest round-trip number; NaN, `Infinity`, `-Infinity` are the strings `"NaN"`, `"Infinity"`, `"-Infinity"` | `float` / `double` (the three non-finite values native) | `float` / `double` (non-finite native) |
| `decimal(p,s)`, and `uint64` (`decimal(20,0)`) | `bytes`, `org.apache.kafka.connect.data.Decimal`, parameters `scale` and `connect.decimal.precision` | base64 of the unscaled value's two's complement | `bytes` with `logicalType: decimal`, `scale`, `precision`, and the `connect.*` properties | `confluent.type.Decimal` (`value` the unscaled bytes, `precision` the value's digit count, `scale`), with `precision` and `scale` in `field_meta` |
| `string` | `string` | string | `string` | `string` |
| `json` | `string`, `io.debezium.data.Json` | the JSON's text, as our log has it (compact) | `string`, `connect.name` | `string` |
| `binary` | `bytes` | standard base64 | `bytes` | `bytes` |
| `uuid` | `string`, `io.debezium.data.Uuid` | hyphenated lowercase text | `string`, `connect.name` | `string` |
| `date` | `int32`, `io.debezium.time.Date` | days since 1970-01-01 | `int`, `connect.name` | `int32` |
| `time` | `int64`, `io.debezium.time.MicroTime` | microseconds, the raw `i64` (MySQL's `-123:45:06.789012` is -445506789012) | `long`, `connect.name` | `int64` |
| `timestamp_ntz` | `int64`, `io.debezium.time.MicroTimestamp` | microseconds since the epoch | `long`, `connect.name` | `int64` |
| `timestamp_tz` | `string`, `io.debezium.time.ZonedTimestamp` | ISO text in UTC with `Z` and six fraction digits | `string`, `connect.name` | `string` |
| `list<T>` | `array` of `T` | array | `array`, items `["null", T]` when the element is nullable | `repeated T` (scalars packed); a null element is refused |

**In Protobuf (M20e, probe K12).** The `.proto` file is the one Confluent's
`ProtobufConverter` 8.4.1 derives with `optional.for.nullables=true`: package `<topic>`, message
`Key` or `Envelope`, `Value`, `Source` and `block` nested, fields numbered from 1. An optional
column is an `optional` field (written whenever it holds a value), a required one a plain field
(not written at its default). Debezium's semantic names don't reach the `.proto`: a `Date` is a
plain `int32`, a `ZonedTimestamp` a plain `string`. The message is framed `0x00`, the id, `0x00`
(the message index), the message. An array with a null element is refused (D-M20e.2), since a
repeated field can't hold a null and the converter fails on one. A null array, though, is
absent on the wire and reads as an empty one: a `repeated` field has no presence, even with
`optional.for.nullables` (K12's capture has `repeated int32 c_int_array = 17;`, absent on both
sides), as in Debezium's own output. Fields are numbered by position in the log's schema, so a
dropped column renumbers the ones after it, and so does a column added before the last (MySQL and
MariaDB order by `ORDINAL_POSITION`, so `ADD COLUMN … FIRST|AFTER x` does; PostgreSQL's always
appends). A shifted field that lands on another type's number is refused by the registry
(`FIELD_SCALAR_KIND_CHANGED`) and the table halts; one that lands on its own type's number passes
silently, and a consumer with generated classes or pinned to an earlier version reads the later
columns under the wrong names (readers that decode with the writer's schema, by id, are right).
The divergences are the seven
above, in their Protobuf types (the codec's `debezium-protobuf` golden README). The writer is
ours, the text and the bytes alike (D-M20e.3); `crates/data-avalanche-codec/tests/debezium_protobuf_golden.rs`
decodes both sides with `prost-reflect` and compares them.

The key is `<topic>.Key` (the identifier's columns, required); the value is `<topic>.Envelope`
version 2 (`before`, `after`, `source`, `transaction`, `op`, `ts_ms`, `ts_us`, `ts_ns`, in
Debezium 3.8's order), where `<topic>` is `<name>.<schema>.<table>` (MySQL: `<name>.<database>.<table>`),
as the codec's public `debezium_topic(&TableRef, &DebeziumSource)` returns it (unit-tested for
both forms). The envelope's `ts_ms`, `ts_us` and `ts_ns` are the encode time (D-M20b.8).

**Divergences** (D-M20b.3 as amended 2026-12-23). The golden tests assert each by field name; none
is normalized away, and every other field is equal. The reason is each one's: forced by what our
log carries, or chosen.
1. **`bigint unsigned` is `decimal(20,0)`** (chosen). Debezium's default writes `int64`, so
   `u64::MAX` is `-1`; we keep the exact value, as `bigint.unsigned.handling.mode=precise` would
   (measured: `c_ubigint`).
2. **Microsecond time types at every precision** (forced). Debezium's `adaptive` mode writes
   `io.debezium.time.Time` and `Timestamp` (milliseconds) for a column of precision 0 to 3; our log
   doesn't carry the precision. Every fixture time column is precision 6, so the golden has no
   column for this: the test asserts that no golden message has a millisecond time type. The same
   holds for `ZonedTimestamp`, which we write with six fraction digits where Debezium pads to the
   column's precision: they agree at 6.
3. **An unconstrained PostgreSQL `numeric` is a string** (forced). Debezium writes
   `io.debezium.data.VariableScaleDecimal` (`{scale, value}`); our log's type for it is `Utf8`
   (`numeric_overflow_action: string`), so the envelope writes the decimal's text, as
   `decimal.handling.mode=string` would (measured: `c_numeric_any`).
4. **PostgreSQL `jsonb` is compact** (forced). Debezium writes PostgreSQL's own spaced text
   (`{"a": [1, 2.5, null], "b": "x"}`); Hop 1 parses a `jsonb` and our log holds the compact text
   (`{"a":[1,2.5,null],"b":"x"}`). Same JSON, same type: the golden test compares it parsed.
5. **MySQL `tinyint(1)` is `boolean`** (forced: our source's boolean detection). Debezium writes
   `int8` `1`.
6. **MySQL `tinyint` is `int16`** (forced: our log's `Int16`, a lossless widening). Debezium
   writes `int8`.
7. **MySQL `set` is a list** (forced). Debezium writes `io.debezium.data.EnumSet`, the text
   `"a,b"`. Our log doesn't mark a MySQL `set` (a `List<Utf8>` without a logical tag), so the
   envelope writes an `array` of `string`. The values are equal. (D-M20b.3 expected to join a
   marked set into Debezium's text; the envelope has no such branch, and no log marks one.)

Three more MySQL columns differ the same way, forced by an untagged log type, with equal values
(Task 5, asserted by name): `enum` (`Utf8`) is a plain `string` where Debezium writes
`io.debezium.data.Enum` with its `allowed` values (`c_enum`); `bit(n)` (`Binary`) is plain `bytes`
where Debezium writes `io.debezium.data.Bits` with its `length` (`c_bit`); `year` (`Int32`) is a
plain `int32` where Debezium writes `io.debezium.time.Year` (`c_year`).

**Unchanged TOAST (D-M20b.4, refined by K7).** A column PostgreSQL left out of the stream is
written as Debezium's default placeholder `__debezium_unavailable_value` (28 bytes) in the column
type's own form, as Debezium does (measured on `k7_pg.keyed`, with `NOT NULL` or without; the
`bytea[]` and `uuid[]` forms against a real connector at M21n):
- text in `text` and `json`/`jsonb`;
- its UTF-8 bytes in `bytea`;
- a one-element list of the text in `text[]`;
- a one-element list of its bytes in `bytea[]`;
- a one-element list of `b68a35a7-17ad-35b3-af2a-ae46edb4545a` in `uuid[]` (Java's
  `UUID.nameUUIDFromBytes` of its bytes);
- the 28 bytes as numbers in `int[]` and `bigint[]`, and as day numbers in `date[]` (measured
  against a real connector at M21n).

Any other type is null. Debezium writes null too for each one measured (at M21n, and by the code review
before it: arrays of `smallint`, `numeric`, `real`, `double precision`, `boolean`, `time` and timestamps); an `interval[]` column isn't in its
messages at all. (Debezium's own remedy is `REPLICA IDENTITY FULL`: stated in D-M20b.4, not measured.)
A key column that was unchanged TOAST takes the before-image's value, since the placeholder isn't
the key.

**A truncate (D-M20b.6)** is a message with op `t`, a null key, and null `before` and `after`.
Debezium skips truncates by default (`skipped.operations=t`); ours are kept, as the changelog
keeps every change. This is a decision, not a measurement: K7 captured no truncate.

**A key change (measured on both connectors).** An update that changes the key is split as
Debezium splits it, into three messages: a `d` under the old key (its `before` the old row; with
PostgreSQL's default identity, the key alone), the old key's tombstone (with `tombstones`), and a
`c` under the new key (its `after` the new row). A keyless table's update is never split, and a
keyless table's delete gets no tombstone, since a tombstone is a key's. Tombstones (D-M20b.7) are
optional, one after each delete: a key and a null value. A snapshot row has op `r` and
`source.snapshot` `"incremental"` (D-M20b.5; stream events `"false"`).

**The `source` block (Q-M20b-1, decided B: a decision, not a measurement).** The block is `io.debezium.connector.<connector>.Source`
version 1 (`postgresql`, `mysql`, `mariadb`: the MariaDB schema is assumed to have MySQL's
fields, and no golden checks it). From the log it takes `ts_ms`, `ts_us` and `ts_ns` (the commit
time `_ts`, a decision, D-M20b.8), PostgreSQL's `lsn` and MySQL's `file` (the base name plus the six-digit
file index), `pos` and `row`. From the per-source `DebeziumSource` it takes `name`, `version`, and
for MySQL and MariaDB `server_id` and `binlog_base`; the transaction's GTID comes from
`LogTxn::txn` in GTID mode and is null in file/position mode. PostgreSQL's `txId` and `xmin` stay
null (Debezium declares them optional). The golden comparison normalizes these only (D-M20b.9):
the envelope's `ts_*`, `source.version`, `sequence`, `txId`, `xmin`, and MySQL's `thread`, `query`
and `pos` (our `end_log_pos` isn't Debezium's `pos`, measured).

**The `source` block of an event read from Kafka (M21h, 1.5.0; D-M21h.2, a decision).** No Debezium
connector reads from Kafka, so the `kafka` connector's block is our own,
`io.data_avalanche.connector.kafka.Source` version 1: Debezium's nine common fields (`version`,
`connector`, `name`, `ts_ms`, `snapshot`, `db`, `sequence`, `ts_us`, `ts_ns`), then `schema`,
`table` and `topic` (required strings), `partition` (an optional int32) and `offset` (an optional
int64). `db` is the source's `source.kafka.prefix` (empty without one), from `_source_db`; `topic`
is the source's topic template (`DebeziumSource.topics`) filled with the table's names; `partition`
and `offset` come from the event's `_seq`. They are null for one event only, a snapshot job's
truncate (a `T` in a snapshot log): the pipeline makes it, and its `_seq` is the last message's
committed for any table (D-M21h.7). `ts_*` are `_ts`: the upstream event's commit time, or the
message's timestamp when the event has none (an upsert topic's row); a job's truncate has the time
the job made it. `snapshot` is `"incremental"`
for an `r`, which only the upstream's snapshot rows are: a replay keeps each event's op.

**Two notes for consumers.**
- **A key-only before-image has nulls where Debezium has fallbacks.** For a default-identity
  delete, or the old row of a key change, Debezium writes the nullable columns as null and a
  `NOT NULL` column as its type's fallback (`int` `0`, `int[]` `[]`), and its schema marks that
  column required (`"optional": false`; measured on `k7_pg.keyed`'s `n` and `a`). Our log keeps
  `NOT NULL` only on the identifier, so the envelope's schema marks every non-key column optional
  and writes null there. This is asserted by name (`n`, `a`). It also means JsonConverter's
  "Invalid null value for required field" can't arise from our messages: only key columns are
  required.
- **No Debezium headers.** Debezium also sets `__debezium.newkey` on a key change's `d` and its
  tombstone, `__debezium.oldkey` on the `c`, and four `__debezium.context.*` headers
  (`connectorLogicalName`, `connectorName`, `runId`, `taskId`) on every message. `KafkaMessage`
  has no headers, so the envelope writes none; the golden test asserts Debezium's.

**What a consumer showed (K7).** Debezium's own JDBC sink (3.8.0.Final) rebuilt each server's
table from a topic the envelope wrote, in JSON and in Avro through Confluent's `AvroConverter`.
Differences (each asserted by name): PostgreSQL's infinities land as 0 from JSON
(`JsonConverter` reads the string form of a non-finite float as 0; Debezium's JSON has the same
form); `json`/`jsonb` land as our compact text; MySQL's `set` lands as a `text[]` (divergence 7);
MySQL's negative `time` can't go to PostgreSQL's `time` (the sink's limit, not the envelope's).
With tombstones, PostgreSQL rebuilt in both encodings and MySQL failed (the sink creates a missing
table from the first record of its batch, a tombstone there; the ordering cause is inferred, not
measured): see `Sources_and_Sinks_Expansion.md` §11.2 and D-M20b.7.

**For the sink that produces them (M20c, M20d).** What the envelope leaves to the Kafka sink,
each fact's source named:
- **The topic.** `debezium_topic` is the topic the sink produces a table's events to, and the
  base of its registry subjects (`<topic>-key`, `<topic>-value`, as `AvroSchemas`' docs name
  them); the envelope's schema names (`<topic>.Key`, `<topic>.Envelope`) use the same function.
- **Null keys.** A truncate's message (any table) and every event of a keyless table have a
  null key (`KafkaMessage`'s docs; the code). Kafka refuses a record without a key on a compacted
  topic (`cleanup.policy=compact`): Kafka's documented rule, **not measured** by K1–K7. Our
  truncates are kept by default (D-M20b.6) where Debezium skips them, so a pipeline whose topics
  are compacted would have a truncate refused, and with it, inferred, the flush's transaction.
  M20c decided (D-M20c.6): a keyless table whose topic is compacted is refused (`Permanent`, the
  message names `cleanup.policy`); a truncate on a compacted topic is skipped (no message, logged),
  and on a delete topic it is a message with a null key.
- **Avro names.** In Avro, every part of a record name and every column must be an Avro name
  (`[A-Za-z_][A-Za-z0-9_]*`), or `debezium_avro_schemas` (and `debezium_avro`) refuse the log
  with `CodecError::Writer` (the code; a unit test covers a column). The record names carry the
  topic, so `DebeziumSource.name`, the table's schema and the table name must all be Avro names.
  V-055 lets a pipeline id contain `-` or start with a digit (`^[a-z0-9][a-z0-9_-]{0,62}$`), so a
  topic prefix defaulted to the pipeline id would be refused in Avro for an id like `orders-pg`
  (inferred from the code). M20c/M20d choose the default and its check.
- **MariaDB's InnoDB-based binlog.** With it the source's `@@log_bin_basename` is NULL, so the
  sink's base is the stem of the first file `SHOW BINARY LOGS` lists (`binlog-004477.ibb` gives
  `binlog`), and Debezium's `source.file` is then `binlog.NNNNNN`, not the server's own file name
  (D-M20c.8; the file names are those the source reports, the `source.file` form is the envelope's
  own).
- **A shared topic's key.** When `sink.kafka.topic` lacks `{schema}` or `{table}`, tables share a
  topic and their keys could collide, so the key gains a last, required string field
  `__dbz__physicalTableIdentifier`, valued with the table's `<prefix>.<schema>.<table>`, as
  Debezium 3.8.0.Final's topic router (`ByLogicalTableRouter`, `key.enforce.uniqueness`) writes it:
  its class files were checked, and the value and the field's position come from its
  documentation, not from a run of the router. The key's schema names stay per table
  (`<topic>.Key`); the router's would be the shared topic's. A key column of that name is refused
  (D-M20c.15; `CodecError::Shape`).
- **`DebeziumSource.version`.** The probe and the unit tests claim `"3.8.0.Final"`, the Debezium
  release the envelope is checked against (K7's golden files; the golden comparison takes the
  captured `source.version`, D-M20b.9). That is the version to claim until the envelope is
  checked against another release: a recommendation, not a measurement. The `kafka` connector's
  events match no Debezium release: its `version` is the data-avalanche that wrote them (D-M21h.3).

### Upsert topics: the unwrapped record (M20f, 1.4.0; probe K13)

With `sink.write_mode: mirror` the Kafka sink writes an upsert topic: each row change is one
message, keyed by the row's identifier, its value the row alone, as Debezium 3.8.0.Final writes
through its `ExtractNewRecordState` transform at its defaults (D-M20f.1). The codec's writers
are `upsert_json`, `upsert_avro` and `upsert_protobuf` (with `upsert_avro_schemas` and
`upsert_protobuf_schemas`), on a mirror's `TableChangeSet`, not a log. Measured 2026-12-25
(probe K13) in all three formats, on K12's workloads; the golden files are
`crates/data-avalanche-codec/tests/golden/debezium-unwrap/`, asserted by
`crates/data-avalanche-codec/tests/debezium_upsert_golden.rs`.
- **The key** is the envelope's `<topic>.Key`, unchanged (with `__dbz__physicalTableIdentifier`
  on a shared topic).
- **The value** is the envelope's `after` image as a required struct: JSON `<topic>.Value` with
  `"optional": false`; Avro a record `Value` in namespace `<topic>`, not a union with `null`;
  Protobuf a top-level `message Value` in package `<topic>`, message index `[0]`. Its fields are
  the table's columns (not the lineage), each typed as in the column table above, so the
  divergences above carry over on the image, and so do the `NOT NULL` non-key columns (`n`,
  `a`), which are optional in ours (the log keeps `NOT NULL` for the identifier only).
- **The value has the change set's own columns** (D-M20f.5), the source's at the change, as
  Debezium's after-image and a changelog's events do. The sink's table keeps a dropped or
  renamed column (`Schema_Change_Detection_and_Evolution.md` §7.1.4), but later rows lack it.
- **An unchanged TOAST cell** is the placeholder above, in its type's form (D-M20f.3), measured
  the same as in the envelope, on the update and on the new key's row after a key change.
- **A delete is a tombstone**, the key and a null value, in all three formats. **A new
  divergence:** Debezium's JSON delete isn't a tombstone. `JsonConverter` writes the transform's
  null value with its schema, `{"schema":{…"name":"<topic>.Value"…},"payload":null}`, which a
  compacted topic keeps. Its Avro and Protobuf deletes are null values, as ours. Ours is a
  tombstone in JSON too, so the topic compacts the same whatever the format (chosen, D-M20f.1).
- **A key change** is the old key's tombstone, then the new key's row: the transform drops the
  `d` and keeps its tombstone.
- **No headers.** Debezium adds `__debezium.newkey` to the old key's delete and
  `__debezium.oldkey` to the new key's row, and the `__debezium.context.*` headers to every
  message. We write none.
- **No truncate.** An upsert topic has no message for a truncate: it halts the table
  `SINK_REJECTED` (D-M20f.2). Kafka can't clear a topic, and a mirror doesn't know every key it
  holds.

---

## Hop 1 for a Kafka source (M21c, 1.5.0; DA-SRC-42, KS-P4)

A Kafka source's values are decoded by the inverse of Hop 3c (`data-avalanche-codec`'s `decode`
module; the encoders' golden files test it both ways). The column types come from the writer's
Connect schema, which a JSON message carries (`schemas.enable=true`; a schemaless message halts
the table, KS-P3, D-M21c.1) and an Avro or Protobuf message reads from the registry by its id.
Nullability is the Connect schema's `optional`. There are no declared columns.

| Connect type, semantic name | Column type |
|---|---|
| `int8`, `int16` | `Int16` |
| `int32`, `int64` | `Int32`, `Int64` |
| `float`, `double` | `Float32`, `Float64` |
| `boolean` | `Bool` |
| `string` | `Text` |
| `bytes` | `Bytes` |
| `Decimal` (bytes) | `Numeric(p, s)`: `p` from `connect.decimal.precision`, else `precision`, else 38 |
| `Decimal` with `p` > 38 | under `numeric_overflow_action: string`, `Text`; under `error`, `NUMERIC_OVERFLOW` |
| `VariableScaleDecimal` | `Text`, the decimal's digits |
| `Date` (Debezium's or Connect's) | `Date` |
| `Time`, `MicroTime`, `NanoTime` | `Time` |
| `Timestamp`, `MicroTimestamp`, `NanoTimestamp` | timestamp without zone |
| `ZonedTimestamp` | timestamp with zone (the ISO text, parsed by `jiff`) |
| `Uuid` | `Uuid` |
| `Json` | `Json` |
| a struct or a map | `Json` (bytes as base64) |
| an array of primitives | `Array` of the element's type |
| an array of arrays, structs, maps or `Json` | `Json` |
| any other semantic name | its Connect base type |

- **The placeholder.** Debezium's `__debezium_unavailable_value` is `ColumnValue::Unchanged`, in
  each form a column type gives it:
  - a text form: the text itself, the text as a JSON string (a `jsonb[]` element), or an
    `hstore`'s JSON object of the one pair `{placeholder: placeholder}`;
  - its bytes;
  - an `hstore`'s map of that one pair;
  - a one-element list of a text form, of its bytes, or of its UUID (`uuid[]`);
  - the bytes as numbers.

  Under `binary.handling.mode` there is no encoded form to recognise (measured 2027-01-01, Debezium
  3.8, PostgreSQL 19, JSON converter): `base64` and `base64-url-safe` send NULL for an unchanged
  `bytea` and `bytea[]`; `hex` sends the plain placeholder for `bytea` and NULL for `bytea[]`.

  Debezium sends NULL for other large (TOAST) values that an update didn't change (measured there and
  by the code review before it): arrays of `smallint`, `numeric`, `real`, `double precision`,
  `boolean`, `time` and timestamps, and a `varbit`. Nothing tells it from a real NULL. Under `REPLICA IDENTITY FULL`
  every such value comes whole, in all four modes.

  A text form counts in any text column, as Protobuf has no semantic types (D-M21n.4). A value that
  only names the placeholder is data.
- **The envelopes** (`source.kafka.envelope`, D-M21c.3). `debezium`: `c` Insert, `u` Update, `d`
  Delete, `r` Snapshot (an upsert as a live change), `t` Truncate; a tombstone is skipped; the
  columns are `after`'s schema, else `before`'s. `upsert`: a row is an Update, a tombstone is a
  Delete whose before-image is the key's fields, and a row whose `__deleted` is `"true"` is a
  Delete (`__deleted` is never a column). A scalar key (`ExtractField$Key`) names no field: the
  table's identifier comes from `tables.primary_key` (without it, a mirror's table halts
  `NO_IDENTIFIER`), and when that is one column a tombstone is a Delete of it, the key its value
  read through the column's type. Without a one-column identifier (a keyless changelog table, or
  several columns), its rows read but a scalar-keyed tombstone halts the table
  `TABLE_NOT_REPLICABLE`: `tables.primary_key` must name its one column.
- **Overrides** (`tables.column_type_overrides`, D-M21c.10) apply as the database sources' do:
  `string` is the value's text (numbers, decimals and UUIDs as text, dates and times as ISO text,
  a timestamp with zone with a `Z`, JSON as its text, a list as a JSON array; a byte column has no
  text and halts `SCHEMA_MISMATCH`); a type Hop 2 already stores keeps the value; a lossless
  conversion (`ColumnValue::convert`) converts it; any other override halts the table at
  schema resolution (`SCHEMA_MISMATCH`).
- **What Protobuf loses** (D-M21c.11, K12). Confluent's Protobuf converter drops Connect's
  semantic names: a date arrives as `int32`, timestamps as `int64`, and `timestamptz`, `uuid` and
  `jsonb` as `string`. They land as those types; reading an `int32` back as a date would be an
  override beyond Hop 2's conversions (carried past 1.5.0). Also unmapped:
  - Google's wrapper types (`wrapper.for.nullables`), `google.protobuf.Timestamp` and
    `google.type.*` read as structs, so as `Json`;
  - a real `oneof` reads as optional fields;
  - a `map<..., confluent.type.Decimal>` value has no `field_meta`, so its declared scale is 0 and
    a value at another scale is refused;
  - with the converter's default `optional.for.nullables=false`, plain proto3 fields read as
    required (K12 ran with `true`), and a NULL becomes its type's default: a plain field's NULL
    reads as `0` or `""`. A NULL decimal (`confluent.type.Decimal`, `VariableScaleDecimal`) is an
    unset message, which reads as null; its column stays `NOT NULL` as declared. Confirmed in M21d
    (V3, Debezium's `ProtobufConverter` at its defaults, PostgreSQL 19): the lake's rows held a NULL
    decimal as null and a NULL text as `""`. A decimal set
    without its value's bytes is refused (Confluent writes a zero as one `0x00`).
- **A null identifier.** A change with a null in an identifier column (its after-image, a
  delete's before-image) halts its table `NULL_IDENTIFIER`, the buffers' own code, in any
  encoding: its key would merge with another's.
- **Hostile schemas.** Avro and Protobuf schemas are bounded: a recursive schema, or one past
  100,000 nodes or 64 levels, is refused. A Protobuf schema's messages are refused lazily, per
  message, when a message of one is read (a recursive message nothing reads halts nothing), and
  the messages of one schema together are capped at 1,000,000 nodes.
- **A replayed delete's before-image.** A replayed message's row is projected onto the table's
  schema (D-M21c.7), so a replayed upsert-topic tombstone's before-image is full width with nulls,
  where the live one is key-only (a live `__deleted: "true"` delete is full width already). A
  changelog sink's before-image differs between a replay and the live stream.
- **Interleaved writers (DA-SRC-44, fixed in M21d: the hold rule, S-M21d.1 and S-M21d.3).** A
  multi-partition topic read with lag holds writers from before and after an upstream `ALTER` side
  by side, since its partitions pass the change at different offsets. A live message whose
  writer's columns the table's schema holds is read into the schema, as a replayed message is
  (D-M21c.7): each of its columns one of the schema's by name, of the same type or one the
  schema's widens, nullable only where the schema's is; and each column it lacks none of the
  table's identifier columns, whatever its nullability (so a Protobuf writer at the converter's
  defaults, every scalar required, is held too). Any other writer is a schema signal (Data-Flow
  Phase 2c) of its columns and of the table's non-identifier columns it lacks, those kept and
  nullable. A column added upstream is one signal, then the older writers' messages read into the
  wider schema. A column dropped upstream is never signalled, not even by a later signal: it stays
  in the table, null in the rows written since, and the table's columns only grow. A rename adds
  the new name, and the old one stays, null. An identifier column a writer lacks halts the table.
- **Avro references.** An Avro writer's schema that references others (a named type of another
  subject) is read with them: their named types are defined first, in any order.
- **Avro names and subjects.** An Avro record name can't hold `-`. Under `subject_strategy:
  record` or `topic_record`, a topic like `db-1.public.t` names a record Debezium sanitises, so
  the subject won't match: use `topic`, or Debezium's sanitised names. This bites only where the
  source builds a subject: the start's fallback to the registry (no value message in the window,
  or no key from one). Messages are read by their schema id, so decoding is unaffected.

---

## Schema Resolution Lifecycle

The Accumulator must build a stable Arrow schema for each table before processing the first
event. The resolution sequence is:

```
1. [Replication path] — on first Relation message for a table:
   a. Extract column OIDs (PG) or column type codes (MySQL)
   b. Resolve each column to a ColumnValueType using the tables above
   c. Compute the Arrow DataType for each ColumnValueType
   d. Build and cache the Arrow Schema

2. [Snapshot path] — at start of COPY / SELECT for a table:
   a. Query information_schema (or pg_attribute) for column type OIDs and names
   b. Same resolution as step 1b–d

3. On schema_evolution interval (if method = query):
   a. Re-query source for current column list
   b. Compare with cached schema
   c. On new nullable column: extend Arrow Schema + update Iceberg schema via catalog
   d. On type change or column drop: evaluate safe vs unsafe (see DDL Classification below)

4. [MySQL only] — after TABLE_MAP_EVENT:
   a. Update cached table_id → column_type mapping
   b. If column count differs from cached schema → trigger schema_evolution check immediately
```

---

## DDL Classification (Safe vs Unsafe — resolves G-19 partially)

Applies when a schema change is detected during `schema_evolution` detection:

| Change | Classification | Action |
|--------|---------------|--------|
| Add nullable column | **Safe** | Add column to Arrow schema + Iceberg schema; fill `null` for historical rows |
| Add column with DEFAULT | **Safe** | Same as above; emit WARN that historical rows will be NULL not the DEFAULT |
| Widen numeric type (e.g. `int` → `bigint`, `float` → `double`) | **Safe** | Update column type in Arrow schema + Iceberg schema |
| Increase varchar length | **Safe** | No schema change needed (string is string) |
| Drop column | **Unsafe** | Halt the affected table; log ERROR; continue others |
| Rename column | **Unsafe** | Halt; treat as drop + add (two-step process requiring config annotation) |
| Narrow numeric type | **Unsafe** | Halt; log ERROR |
| Change base type (e.g. `int` → `text`) | **Unsafe** | Halt; log ERROR |
| PG ENUM: add new label | **Safe** | No Iceberg schema change needed (stored as string) |
| PG ENUM: rename/drop label | **Unsafe** | Halt; log ERROR |
| MySQL TINYINT(1) to TINYINT | **Safe** | Toggle from `boolean` to `int`; requires manual config override to re-enable |

---

## Implied Config Additions

The following config fields are needed to support this mapping specification and do not
currently exist in `Configuration_file_model.md`:

```yaml
defaults:
  source:
    mysql:
      tinyint1_as_bool: true  # optional, default true.
                               # map TINYINT(1) columns to boolean.
                               # requires information_schema query during schema resolution.
      tinyint1_detection: information_schema  # optional, information_schema (default) or none.
                                              # 'none' disables the detection query; all TINYINT treated as int.
    toast_strategy: carry_forward  # postgres only. carry_forward (default) | re_query.
                                   # carry_forward: use last known value for unchanged TOAST columns.
                                   # re_query: issue a SELECT to fetch current value (adds latency).

  tables:
    column_type_overrides: {}  # optional. map of column name → sink-neutral logical type
                               # (grammar: see "Logical type tags"; never a format-specific name).
                               # e.g.:  public.orders.amount: "decimal(38,10)"
                               # e.g.:  public.orders.payload: "binary"
                               # overrides apply at schema resolution time.
    numeric_overflow_action: string  # optional, string (default) | error.
                                     # action when numeric(P,S) with P > 38 is encountered.
                                     # 'string': store as logical string with a WARN log.
                                     # 'error': halt the table.
```

---

## Validation Rules (to be merged into G-1f master table)

| Constraint | Severity | Message |
|-----------|----------|---------|
| `column_type_overrides` value is not a valid logical type (merged as V-078; per-sink mappability V-087) | error | "invalid logical type `<value>` in column_type_overrides for `<table>.<column>`" |
| `source.mysql.tinyint1_detection: information_schema` with `schema_evolution.method: events` | warning | "tinyint1_as_bool requires information_schema queries; schema_evolution.method:events cannot detect display width changes — set method:query" |
| `toast_strategy: re_query` with `snapshot_mode: always` | warning | "re_query TOAST strategy on high-volume snapshots may saturate the control connection pool" |
| `numeric_overflow_action: error` and any source table has unscaled `numeric` columns | warning (emitted at schema resolution) | "numeric column `<col>` has no precision declared; overflow action is 'error' which may halt the table unexpectedly — consider explicit column_type_override" |

---

## Sources

This document resolves **G-18** (type mapping table — previously 🔴 Blocker) and partially
resolves **G-19** (DDL classification table).

It depends on the following sources from the notebook index:

- **PostgreSQL: Documentation: 18: Chapter 29. Logical Replication** — pgoutput Relation
  message format, OID-based column type delivery
- **MySQL :: MySQL 8.4 Reference Manual :: 19 Replication** — TABLE_MAP_EVENT column type
  codes, RBR before/after image format
- **Rust — Apache Arrow** — Arrow DataType enum, array builder API
- **Apache Iceberg Rust 0.9.0 Release** — Arrow → Iceberg schema conversion API in iceberg-rust
- **Apache Iceberg Catalogs: Types & How to Choose** — Iceberg type system definition
- **rustcdc** — ColumnValue enum scope and integration contract
- **mysql-binlog-connector-rust** — MySQL column type decoding, ENUM/SET bitmask handling (original
  reference; the implementation uses `mysql_async` / `mysql_common`)
- **pgwire-replication** — PG OID-based column type delivery, TOAST sentinel handling
