"""The manual-test setup's loader (test-infra/manual/README.md).

At start it creates, on each of the three servers (PostgreSQL, MySQL, MariaDB), the databases
DATABASES and in each the tables TABLES, and on MySQL and MariaDB the pipelines' user `cdc`. Then
it writes forever: every table has its own thread and connection, and inserts, updates and deletes
at its own rate. A table's rate is its base rate (RATES, by its place in the database) times
LOADER_SCALE, and it rises and falls on a wave of LOADER_WAVE_MINUTES, each table at its own
phase, so the console's charts move. A table past LOADER_MAX_ROWS deletes more than it inserts.

Environment: PG_HOST, MYSQL_HOST, MARIADB_HOST (empty: that server is skipped), DB_PASSWORD,
LOADER_SCALE (1), LOADER_WAVE_MINUTES (15; 0 = flat), LOADER_MAX_ROWS (20000).
"""

import math
import os
import random
import string
import sys
import threading
import time
from datetime import datetime, timezone

import psycopg
import pymysql

DATABASES = ["shop", "billing", "inventory"]

# Each table: its columns as (name, kind). Every table also has `id` (the primary key) and
# `updated_at`. Kinds: str, int, dec, bool, text, json, ts.
TABLES = {
    "shop": {
        "customers": [("name", "str"), ("email", "str"), ("vip", "bool"), ("profile", "json")],
        "orders": [("customer_id", "int"), ("amount", "dec"), ("status", "str"), ("placed_at", "ts")],
        "order_items": [("order_id", "int"), ("sku", "str"), ("qty", "int"), ("price", "dec")],
        "reviews": [("product_id", "int"), ("stars", "int"), ("body", "text")],
    },
    "billing": {
        "accounts": [("owner", "str"), ("balance", "dec"), ("active", "bool")],
        "invoices": [("account_id", "int"), ("total", "dec"), ("status", "str"), ("due_at", "ts")],
        "payments": [("invoice_id", "int"), ("amount", "dec"), ("method", "str")],
        "ledger": [("account_id", "int"), ("delta", "dec"), ("memo", "text"), ("meta", "json")],
    },
    "inventory": {
        "products": [("sku", "str"), ("title", "str"), ("price", "dec"), ("attrs", "json")],
        "warehouses": [("code", "str"), ("city", "str"), ("open", "bool")],
        "stock": [("product_id", "int"), ("warehouse_id", "int"), ("qty", "int")],
        "movements": [("product_id", "int"), ("qty", "int"), ("reason", "str"), ("moved_at", "ts")],
    },
}

# Changes a second, by the table's place in its database: a slow table, two middling, a busy one.
RATES = [0.5, 3.0, 12.0, 40.0]

PG_TYPES = {"str": "varchar(64)", "int": "bigint", "dec": "numeric(14,2)", "bool": "boolean",
            "text": "text", "json": "jsonb", "ts": "timestamptz"}
MY_TYPES = {"str": "VARCHAR(64)", "int": "BIGINT", "dec": "DECIMAL(14,2)", "bool": "TINYINT(1)",
            "text": "TEXT", "json": "JSON", "ts": "DATETIME(6)"}

PASSWORD = os.environ.get("DB_PASSWORD", "avalanche")
SCALE = float(os.environ.get("LOADER_SCALE", "1"))
WAVE = float(os.environ.get("LOADER_WAVE_MINUTES", "15")) * 60
MAX_ROWS = int(os.environ.get("LOADER_MAX_ROWS", "20000"))
STATUSES = ["new", "paid", "shipped", "cancelled", "refunded", "open", "closed"]


def log(msg):
    print(f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}", flush=True)


def value(kind):
    if kind == "str":
        return random.choice(STATUSES) if random.random() < 0.3 else "".join(
            random.choices(string.ascii_lowercase, k=random.randint(4, 20)))
    if kind == "int":
        return random.randint(1, 100000)
    if kind == "dec":
        return round(random.uniform(0, 10000), 2)
    if kind == "bool":
        return random.random() < 0.5
    if kind == "text":
        return " ".join("".join(random.choices(string.ascii_lowercase, k=random.randint(2, 9)))
                        for _ in range(random.randint(3, 40)))
    if kind == "json":
        return '{"k": %d, "tag": "%s", "ok": %s}' % (
            random.randint(0, 999), random.choice(STATUSES), random.choice(["true", "false"]))
    if kind == "ts":
        return datetime.now(timezone.utc).replace(tzinfo=None)
    raise ValueError(kind)


class Engine:
    """One server: how to connect, create the schema, and its SQL dialect."""

    def __init__(self, name, host, port):
        self.name, self.host, self.port = name, host, port
        self.pg = name == "postgres"

    def connect(self, db):
        if self.pg:
            return psycopg.connect(host=self.host, port=self.port, user="avalanche",
                                   password=PASSWORD, dbname=db, autocommit=True, connect_timeout=5)
        return pymysql.connect(host=self.host, port=self.port, user="root", password=PASSWORD,
                               database=db, autocommit=True, connect_timeout=5)

    def setup(self):
        if self.pg:
            admin = self.connect("avalanche")
            for db in DATABASES:
                if not admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db,)).fetchone():
                    admin.execute(f'CREATE DATABASE "{db}"')
            admin.close()
        else:
            admin = pymysql.connect(host=self.host, port=self.port, user="root", password=PASSWORD,
                                    autocommit=True, connect_timeout=5)
            with admin.cursor() as c:
                for db in DATABASES:
                    c.execute(f"CREATE DATABASE IF NOT EXISTS `{db}`")
                c.execute(f"CREATE USER IF NOT EXISTS 'cdc'@'%' IDENTIFIED BY '{PASSWORD}'")
                c.execute("GRANT SELECT, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'cdc'@'%'")
            admin.close()
        for db in DATABASES:
            conn = self.connect(db)
            for table, cols in TABLES[db].items():
                types = PG_TYPES if self.pg else MY_TYPES
                key = ("id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY" if self.pg
                       else "id BIGINT AUTO_INCREMENT PRIMARY KEY")
                stamp = ("updated_at timestamptz NOT NULL DEFAULT now()" if self.pg
                         else "updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)")
                body = ", ".join([key] + [f"{c} {types[k]}" for c, k in cols] + [stamp])
                self.execute(conn, f"CREATE TABLE IF NOT EXISTS {table} ({body})")
            conn.close()
        log(f"{self.name}: databases {', '.join(DATABASES)} ready")

    def execute(self, conn, sql, args=None):
        if self.pg:
            return conn.execute(sql, args)
        c = conn.cursor()
        c.execute(sql, args)
        return c

    def now(self):
        return "now()" if self.pg else "CURRENT_TIMESTAMP(6)"


class Table(threading.Thread):
    """One table's writer: its own connection, its own rate."""

    def __init__(self, engine, db, table, cols, base, phase):
        super().__init__(daemon=True, name=f"{engine.name}/{db}.{table}")
        self.engine, self.db, self.table, self.cols = engine, db, table, cols
        self.base, self.phase = base * SCALE, phase
        self.done = {"insert": 0, "update": 0, "delete": 0, "error": 0}
        self.lo = self.hi = self.rows = self.ops = 0

    def rate(self, t):
        if WAVE <= 0:
            return self.base
        return max(self.base * (1 + 0.8 * math.sin(2 * math.pi * t / WAVE + self.phase)), 0.05)

    def bounds(self, conn):
        row = self.engine.execute(conn, f"SELECT min(id), max(id), count(*) FROM {self.table}").fetchone()
        self.lo, self.hi, self.rows = row[0] or 0, row[1] or 0, row[2]

    def one(self, conn):
        e, t = self.engine, self.table
        self.ops += 1
        if self.ops % 50 == 0:  # deletes eat the lowest ids: aim within the rows there are
            lo, hi = e.execute(conn, f"SELECT min(id), max(id) FROM {t}").fetchone()
            self.lo, self.hi = lo or 0, hi or 0
        insert, update = (0.3, 0.6) if self.rows > MAX_ROWS else (0.5, 0.85)
        r = random.random()
        if r < insert or self.hi == 0:
            names = [c for c, _ in self.cols]
            marks = ", ".join(["%s"] * len(names))
            sql = f"INSERT INTO {t} ({', '.join(names)}) VALUES ({marks})"
            args = [value(k) for _, k in self.cols]
            if e.pg:
                self.hi = e.execute(conn, sql + " RETURNING id", args).fetchone()[0]
            else:
                self.hi = e.execute(conn, sql, args).lastrowid
            self.lo = self.lo or self.hi
            self.rows += 1
            self.done["insert"] += 1
        elif r < update:
            col, kind = random.choice(self.cols)
            e.execute(conn, f"UPDATE {t} SET {col} = %s, updated_at = {e.now()} {self.some_row()}",
                      (value(kind), random.randint(self.lo, self.hi)))
            self.done["update"] += 1
        else:
            gone = e.execute(conn, f"DELETE FROM {t} {self.some_row()}", (random.randint(self.lo, self.hi),))
            self.rows -= max(gone.rowcount, 0)
            self.done["delete"] += 1

    def some_row(self):
        """The first row at or after a random id: deletes leave gaps, and an id in one names no row,
        so aiming at it would make the table outgrow LOADER_MAX_ROWS and its updates miss."""
        if self.engine.pg:  # PostgreSQL has no DELETE … LIMIT
            return f"WHERE id = (SELECT id FROM {self.table} WHERE id >= %s ORDER BY id LIMIT 1)"
        return "WHERE id >= %s ORDER BY id LIMIT 1"  # MySQL refuses a subquery on the same table

    def run(self):
        start = time.monotonic()
        while True:
            try:
                conn = self.engine.connect(self.db)
                self.bounds(conn)
                due = time.monotonic()
                while True:
                    self.one(conn)
                    due += 1 / self.rate(time.monotonic() - start)
                    pause = due - time.monotonic()
                    if pause > 0:
                        time.sleep(pause)
                    elif pause < -5:
                        due = time.monotonic()  # behind by more than 5 s: don't burst to catch up
            except Exception as err:  # a server restarted, a connection dropped: reconnect
                self.done["error"] += 1
                log(f"{self.name}: {type(err).__name__}: {err}; reconnecting in 2 s")
                time.sleep(2)


def main():
    engines = [Engine(n, os.environ.get(h, ""), p) for n, h, p in
               [("postgres", "PG_HOST", 5432), ("mysql", "MYSQL_HOST", 3306),
                ("mariadb", "MARIADB_HOST", 3306)]]
    engines = [e for e in engines if e.host]
    for e in engines:
        while True:
            try:
                e.setup()
                break
            except Exception as err:
                log(f"{e.name}: not ready ({type(err).__name__}: {err}); retrying in 3 s")
                time.sleep(3)
    open("/tmp/ready", "w").close()
    writers = []
    for e in engines:
        for db in DATABASES:
            for i, (table, cols) in enumerate(TABLES[db].items()):
                writers.append(Table(e, db, table, cols, RATES[i], random.uniform(0, 2 * math.pi)))
    for w in writers:
        w.start()
    total = sum(w.base for w in writers)
    log(f"{len(writers)} tables, base rate {total:.0f} changes/s (scale {SCALE}, wave {WAVE / 60:.0f} min)")
    last = {w.name: dict(w.done) for w in writers}
    while True:
        time.sleep(60)
        lines = []
        for w in writers:
            d = {k: w.done[k] - last[w.name][k] for k in w.done}
            last[w.name] = dict(w.done)
            lines.append(f"  {w.name}: {d['insert']}i {d['update']}u {d['delete']}d"
                         + (f" {d['error']} errors" if d["error"] else "") + f", ~{w.rows} rows")
        log("the last minute:\n" + "\n".join(lines))


if __name__ == "__main__":
    sys.exit(main())
