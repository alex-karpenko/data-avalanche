"""O3's Spark reader (tests/probe_o3.rs runs it in apache/spark:4.3.0-python3).

Prints one `O3 spark ...` line per read: the schema Spark settled on and the rows as strings
(cast in the JVM, so Python's datetime range never decides), or the read's error.
"""
import sys

from pyspark.sql import SparkSession, functions as F

PASS = sys.argv[1] if len(sys.argv) > 1 else "default"

spark = SparkSession.builder.appName("o3").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

EDGES = [
    "time_plus_838h", "time_minus_838h", "date_plus_infinity", "date_minus_infinity",
    "timestamptz_plus_infinity", "timestamptz_minus_infinity",
    "timestamp_plus_infinity", "timestamp_minus_infinity",
    "time_control", "date_control", "timestamptz_control", "timestamp_control",
]


def error(e):
    text = str(e).strip().splitlines()
    head = next((l for l in text if "Exception" in l or "Error" in l or "Illegal" in l), text[0] if text else "")
    return head[:300]


def reader(enc):
    if enc == "parquet":
        return spark.read.option("mergeSchema", "true").parquet
    if enc == "jsonl":
        return spark.read.json
    if enc == "csv":
        # RFC 4180 doubles a quote inside a quoted field; Spark's default escape is a backslash.
        return spark.read.option("header", "true").option("escape", '"').csv
    return spark.read.format("avro").load


def show(label, load):
    try:
        df = load()
        schema = ", ".join(f"{f.name}:{f.dataType.simpleString()}" for f in df.schema.fields
                           if f.name in ("uid", "doc", "amount", "at", "day", "clock", "note", "dt", "v"))
        cols = [c for c in ("id", "_op", "name", "note", "dt", "uid", "doc", "clock", "day", "at", "v") if c in df.columns]
        order = "_seq" if "_seq" in df.columns else "id"
        rows = df.orderBy(order).select([F.col(c).cast("string").alias(c) for c in cols]).collect()
        print(f"O3 spark[{PASS}] {label}: ok schema [{schema}] rows {[tuple(r) for r in rows]}", flush=True)
    except Exception as e:  # noqa: BLE001 — the probe records every failure
        print(f"O3 spark[{PASS}] {label}: FAILED {error(e)}", flush=True)


for table in ("orders", "orders_basic"):
    for enc in ("parquet", "jsonl", "csv", "avro"):
        show(f"{enc} {table}", lambda enc=enc, table=table: reader(enc)(f"/data/{enc}/app/{table}"))

# A Parquet file with a UUID column, read with a schema that names the column as a string or
# binary, or leaves it out.
for ddl in ("id bigint, uid string", "id bigint, uid binary", "id bigint, name string"):
    show(f"parquet orders schema({ddl})", lambda ddl=ddl: spark.read.schema(ddl).parquet("/data/parquet/app/orders"))

for name in EDGES:
    for enc in ("parquet", "avro"):
        show(f"{enc} {name}", lambda enc=enc, name=name: reader(enc)(f"/data/{enc}/app/{name}"))

spark.stop()
