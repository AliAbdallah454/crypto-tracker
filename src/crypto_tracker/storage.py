"""Read and write the lake the same way on the local disk and on S3.

The lake's root comes from $LAKE_ROOT: `data` by default (your laptop), or `s3://<bucket>` (on
AWS, set by the ECS task definitions). Every dataset is a folder under it:

    <root>/trades/date=2026-12-05/...             bronze: every trade from the stream
    <root>/candles/symbol=BTCUSDT/year=.../...    bronze: official Binance candles (backfill)
    <root>/elon_posts/source=x/year=.../...       bronze: Elon Musk's posts
    <root>/candles_live/date=2026-12-05/...       silver: candles built from the stream

Paths are plain strings, since pathlib can't hold an s3:// URL.
"""

import os
import tempfile
import threading
import uuid
from pathlib import Path

import duckdb

LAKE_ROOT = os.environ.get("LAKE_ROOT", "data").rstrip("/")

_session = None
_session_lock = threading.Lock()


def lake_path(*parts: str) -> str:
    return "/".join([LAKE_ROOT, *parts])


def is_s3(path: str) -> bool:
    return path.startswith("s3://")


def _boto_session():
    global _session
    with _session_lock:
        if _session is None:
            import boto3

            _session = boto3.Session()
        return _session


def connect(s3: bool | None = None) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection that can also read and write s3:// paths.

    DuckDB gets the credentials boto3 finds (the ECS task role on AWS, your profile on the
    laptop). They are temporary and boto3 refreshes them, so take a new connection for each
    piece of work rather than keeping one open for hours.
    """
    con = duckdb.connect()
    con.execute(f"SET temp_directory = '{Path(tempfile.gettempdir()) / 'duckdb'}'")  # spill large sorts here
    if s3 if s3 is not None else is_s3(LAKE_ROOT):
        session = _boto_session()
        creds = session.get_credentials().get_frozen_credentials()
        region = session.region_name or os.environ.get("AWS_REGION", "us-east-1")
        options = [f"REGION '{region}'", f"KEY_ID '{creds.access_key}'", f"SECRET '{creds.secret_key}'"]
        if creds.token:
            options.append(f"SESSION_TOKEN '{creds.token}'")
        # An S3-compatible server instead of AWS (e.g. MinIO for tests); boto3 reads the same variable.
        if endpoint := os.environ.get("AWS_ENDPOINT_URL"):
            scheme, host = endpoint.split("://", 1)
            options += [f"ENDPOINT '{host}'", "URL_STYLE 'path'", f"USE_SSL {str(scheme == 'https').lower()}"]
        con.execute("INSTALL httpfs; LOAD httpfs")  # installing is a no-op once done (the image has it)
        con.execute(f"CREATE SECRET lake (TYPE s3, {', '.join(options)})")
    return con


def glob(con: duckdb.DuckDBPyConnection, pattern: str) -> list[str]:
    """Files matching a pattern (`**` included), sorted. Empty if the folder doesn't exist."""
    return sorted(row[0] for row in con.execute("SELECT file FROM glob(?)", [pattern]).fetchall())


def copy_to(con: duckdb.DuckDBPyConnection, select_sql: str, dest: str, options: str = "FORMAT parquet, COMPRESSION zstd") -> int:
    """Write a query's result to one file, all at once. Returns the number of rows.

    Readers never see a half-written file: locally it's written next to `dest` and renamed, and
    an S3 object only appears once its upload has completed.
    """
    if is_s3(dest):
        return con.execute(f"COPY ({select_sql}) TO '{dest}' ({options})").fetchone()[0]
    Path(dest).parent.mkdir(parents=True, exist_ok=True)
    tmp = f"{dest}.{uuid.uuid4().hex}.tmp"
    rows = con.execute(f"COPY ({select_sql}) TO '{tmp}' ({options})").fetchone()[0]
    Path(tmp).replace(dest)
    return rows


def delete(paths: list[str]) -> None:
    local = [p for p in paths if not is_s3(p)]
    for p in local:
        Path(p).unlink(missing_ok=True)
    by_bucket: dict[str, list[str]] = {}
    for p in paths:
        if is_s3(p):
            bucket, key = p.removeprefix("s3://").split("/", 1)
            by_bucket.setdefault(bucket, []).append(key)
    if by_bucket:
        client = _boto_session().client("s3")
        for bucket, keys in by_bucket.items():
            for i in range(0, len(keys), 1000):  # the API's limit per call
                client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]], "Quiet": True})
