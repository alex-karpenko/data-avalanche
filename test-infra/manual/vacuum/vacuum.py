"""The manual-test setup's vacuum: data-avalanche leaves VACUUM to the lake's own maintenance
(System-Overview), so this is that maintenance. It finds every Delta table in the bucket (a
directory holding `_delta_log/`) and vacuums it in delta-rs's Lite mode: only the files that a
committed version removed more than VACUUM_RETENTION_HOURS ago, never a file a running MERGE
reads or has written but not committed. The S3 endpoint and keys come from the AWS_* variables.

  VACUUM_BUCKET            the bucket (lake)
  VACUUM_RETENTION_HOURS   how long a removed file stays, in whole hours (0)
  VACUUM_DRY_RUN=1         count the files, delete nothing
"""
import os

import boto3
from deltalake import DeltaTable

BUCKET = os.environ.get("VACUUM_BUCKET", "lake")
RETENTION_HOURS = int(os.environ.get("VACUUM_RETENTION_HOURS", "0"))
DRY_RUN = os.environ.get("VACUUM_DRY_RUN") == "1"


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
            removed = DeltaTable(f"s3://{BUCKET}/{table}").vacuum(
                retention_hours=RETENTION_HOURS,
                dry_run=DRY_RUN,
                enforce_retention_duration=False,
                full=False,
            )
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
