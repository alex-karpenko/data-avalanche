"""The manual-test setup's vacuum: data-avalanche leaves VACUUM to the lake's own maintenance
(System-Overview), so this is that maintenance. It finds every Delta table in the bucket (a
directory holding `_delta_log/`) and vacuums it in delta-rs's Full mode at the table's own
`delta.deletedFileRetentionDuration` (config.yaml gives every table 15 minutes): the files a
committed version removed that long ago, and any file the log doesn't name that is that old. A
file a running MERGE has written but not committed is younger, so it stays.

Lite mode, which this ran before, deletes every removed file the log still names, whether an
earlier run deleted it or not, and the log names a removed file for the table's retention (7 days
by default): each run deleted more than the last, until after a day they ran back to back and
loaded RustFS enough to cost leases. With the retention at 15 minutes a checkpoint drops a removed
file soon after it expires, and Full mode, which lists the table's files, deletes it even if no run
saw it in the log.

  VACUUM_BUCKET            the bucket (lake)
  VACUUM_DRY_RUN=1         count the files, delete nothing
"""
import os

import boto3
from deltalake import DeltaTable

BUCKET = os.environ.get("VACUUM_BUCKET", "lake")
DRY_RUN = os.environ.get("VACUUM_DRY_RUN") == "1"
RETENTION = "delta.deletedFileRetentionDuration"


def tables(s3, prefix=""):
    """The bucket's table roots under `prefix`, without the trailing slash."""
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=prefix, Delimiter="/"
    )
    dirs = [p["Prefix"] for page in pages for p in page.get("CommonPrefixes", [])]
    if prefix + "_delta_log/" in dirs:
        yield prefix.rstrip("/")
        return
    for d in dirs:
        yield from tables(s3, d)


def main():
    found = list(tables(boto3.client("s3")))
    files = skipped = 0
    for table in found:
        try:
            dt = DeltaTable(f"s3://{BUCKET}/{table}")
            if RETENTION not in dt.metadata().configuration:
                # Made before config.yaml set it: 7 days, so this run deletes nothing young.
                print(f"{table}: no {RETENTION}, the table keeps removed files 7 days")
            removed = dt.vacuum(retention_hours=None, dry_run=DRY_RUN, full=True)
        except Exception as e:  # its commit lost to a pipeline's MERGE: the next run retries
            skipped += 1
            print(f"{table}: skipped: {str(e).splitlines()[0]}")
            continue
        files += len(removed)
        if removed:
            print(f"{table}: {len(removed)} files")
    verb = "to delete" if DRY_RUN else "deleted"
    print(f"{len(found)} tables, {files} files {verb}, {skipped} skipped")
    if found and skipped == len(found):
        # A MERGE takes a few tables' commits at most: every one lost is the store or its keys.
        raise SystemExit("every table skipped: the store or its keys, not the pipelines' MERGEs")


if __name__ == "__main__":
    main()
