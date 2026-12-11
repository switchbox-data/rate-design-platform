"""Write master tables, refusing to overwrite existing ones without ``force``.

Shared by ``build_master_bills_prefect.py`` and ``build_master_bat_prefect.py``.
Every parquet file they write carries :data:`MASTER_TABLE_METADATA` in its
key-value metadata, so readers can tell tables built under the current
conventions from older ones (read it with ``pl.read_parquet_metadata``).
"""

from __future__ import annotations

import shutil
import subprocess
import tempfile
from collections.abc import Iterable
from pathlib import Path

import polars as pl

from utils.post.io import path_or_s3

# Key-value metadata stamped on every master-table parquet file.
# ``billing_kwh_standard_month_v1``: elec_grid_kwh months are taken in the
# utility's local standard time (the months CAIRO bills on), not UTC (RDP-290).
# Tables without this key were built before that fix.
TIMESTAMP_CONVENTION_KEY = "rdp_timestamp_convention"
TIMESTAMP_CONVENTION = "billing_kwh_standard_month_v1"
MASTER_TABLE_METADATA: dict[str, str] = {TIMESTAMP_CONVENTION_KEY: TIMESTAMP_CONVENTION}


def output_exists(uri: str) -> bool:
    """Return True if the directory (local or S3 prefix) holds at least one object."""
    p = path_or_s3(uri.rstrip("/"))
    if not p.exists():
        return False
    if not p.is_dir():
        return True
    return any(True for _ in p.iterdir())


def check_outputs_absent(uris: Iterable[str], *, force: bool) -> None:
    """Raise FileExistsError if any output already exists, unless ``force``.

    Call this before building anything, with every directory the run will
    write, so a refusal happens before work is done and nothing is half-written.
    """
    if force:
        return
    existing = [u for u in uris if output_exists(u)]
    if existing:
        listed = "\n  ".join(existing)
        raise FileExistsError(
            f"{len(existing)} master table output(s) already exist:\n  {listed}\n"
            "Refusing to overwrite. Use a new batch name, or pass --force to overwrite."
        )


def _sync_dir(src: Path, dest: str) -> None:
    if dest.startswith("s3://"):
        subprocess.run(["aws", "s3", "sync", str(src), dest], check=True, capture_output=True)
    else:
        shutil.copytree(src, dest, dirs_exist_ok=True)


def write_parquet_dir(df: pl.DataFrame, output_uri: str) -> None:
    """Write ``df`` as ``data.parquet`` under ``output_uri`` (S3 prefix or local dir)."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="master_table_"))
    try:
        df.write_parquet(tmp_dir / "data.parquet", metadata=MASTER_TABLE_METADATA)
        _sync_dir(tmp_dir, output_uri)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def write_hive_partitioned(df: pl.DataFrame, output_uri: str, partition_col: str) -> None:
    """Write a Hive-partitioned dataset (one parquet per partition value)."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="master_table_all_"))
    try:
        for value, part_df in df.group_by(partition_col):
            part_dir = tmp_dir / f"{partition_col}={value[0]}"
            part_dir.mkdir(parents=True, exist_ok=True)
            part_df.drop(partition_col).write_parquet(part_dir / "data.parquet", metadata=MASTER_TABLE_METADATA)
        _sync_dir(tmp_dir, output_uri)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
