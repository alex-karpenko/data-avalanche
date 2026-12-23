# K7 golden: PostgreSQL 19, `k7_pg.keyed`

Debezium 3.8.0.Final's PostgreSQL connector (pgoutput) and our `PgConnector`, on the same changes
to `k7_pg.keyed`. The table's replica identity is the default. Its columns:
- `id int` primary key;
- `v text` and `t text`;
- `n int NOT NULL` and `a int[] NOT NULL`, the non-key `NOT NULL` columns;
- `ta text[]`, `b bigint[]`, `y bytea` and `j jsonb`.

The wide columns (`t`, `a`, `ta`, `b`, `y`, `j`) are stored out of line and uncompressed
(`SET STORAGE EXTERNAL`), each about 10 kB or more, so they are TOASTed. The probe checks that
with `pg_column_toast_chunk_id` after the insert. Captured 2026-12-23 by probe K7, in the same run
as `pg` and `mysql`.

The workload, one transaction per statement:
1. insert row 1 (`n` 7, `a` 1…3000, `ta` 1000 × `ssssssssss`, `b` 1…2000, `y` 10 000 bytes, `j`
   `{"k": <10 000 j>}`);
2. update `v` to `'b'`, so every wide column is unchanged;
3. change the key (`SET id = 2`);
4. delete row 2.

That is 4 events. Debezium writes 7 messages, 2 of them tombstones, because the key change
becomes three messages.

What the capture shows (Review Focus 3, D-M20b.4, Task 5's review):
- **Unchanged TOAST.** The update has `before: null`, since the default identity sends no old
  tuple. Each wide column is Debezium's placeholder `__debezium_unavailable_value`, in its type's
  form:
  - the text in `t` (`string`) and in `j` (`Json`);
  - its UTF-8 bytes in `y` (`bytes`);
  - a one-element list of the text in `ta`;
  - the bytes as numbers (`[95, 95, 100, …]`, 28 of them) in `a` (`int32`) and `b` (`int64`).

  Ours has each wide column unchanged (an unchanged mask).
- **A key-only before-image** (the delete, and the old row of the key change). Debezium's
  `before` is the key, and the other columns are filled as follows:
  - the nullable columns are null;
  - the `NOT NULL` ones get their type's fallback: `n` `0` and `a` `[]`. Its schema marks `n`
    and `a` `"optional": false`.

  Ours is the key, the rest NULL. Our log keeps `NOT NULL` only on the identifier (the upsert
  schema's columns are nullable), so our envelope's `n` and `a` are optional and null there.
- **The key change** is a `d` under the old key (`{"id":1}`, the old row's key-only
  before-image), then its tombstone, both with the header `__debezium.newkey: {"id":2}`. Then
  comes a `c` under the new key, with `__debezium.oldkey: {"id":1}`. The `c`'s `after` has the
  unchanged wide columns' placeholders. Ours is one `U` event, with the before-image
  `{id: 1}` and the after-image of row 2.
- **Headers.** Every message also carries `__debezium.context.connectorLogicalName`,
  `connectorName`, `runId` and `taskId`.

## Values that vary per run

Recapturing changes these, and only these. The comparisons normalize them (D-M20b.9), or take
them from the golden's own side:
- the envelope's `ts_ms`, `ts_us` and `ts_ns` (Debezium's processing time);
- in `source`: `ts_ms`, `ts_us`, `ts_ns` (the commit time), `lsn`, `sequence` and `txId`;
- the header `__debezium.context.runId`;
- in the Avro files: the schema ids (`avro-schemas.json`'s `id`, and bytes 1–4 of every message),
  and the datum bytes of the fields above;
- in our log: `_ts`, `_lsn`, `_seq`, and every position in `log.json`.

The files, and how to recapture them: `../README.md`.
