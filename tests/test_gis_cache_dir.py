"""Tests for the local GIS cache fallback used by the utility-assignment loaders.

The shared cache root is writable by everyone, but a subfolder made by one user is not
writable by the next.  Reads from such a subfolder must still work, and writes must go
to the per-user cache instead of failing.
"""

from __future__ import annotations

import os
from pathlib import Path

import geopandas as gpd
import pytest
from shapely.geometry import box

from utils.data_prep.resstock.utility_assignment import utils as ua

pytestmark = pytest.mark.skipif(os.geteuid() == 0, reason="root can write to read-only directories")


@pytest.fixture
def read_only_pumas_dir(tmp_path: Path):
    """A writable cache root holding a ``pumas`` folder this user cannot write to."""
    root = tmp_path / "gis"
    pumas_dir = root / "pumas"
    (pumas_dir / "ZZ").mkdir(parents=True)
    gpd.GeoDataFrame({"PUMACE10": ["00100"]}, geometry=[box(0, 0, 1, 1)], crs="EPSG:4326").to_file(
        pumas_dir / "ZZ" / "zz_pumas.shp"
    )
    pumas_dir.chmod(0o555)
    (pumas_dir / "ZZ").chmod(0o555)
    yield root
    pumas_dir.chmod(0o755)
    (pumas_dir / "ZZ").chmod(0o755)


def test_resolver_checks_the_subfolder_it_is_given(read_only_pumas_dir: Path, tmp_path: Path, monkeypatch):
    user_cache = tmp_path / "user_cache"
    monkeypatch.setattr(ua, "_USER_CACHE_DIR", user_cache)

    assert ua._resolve_writable_cache_dir(read_only_pumas_dir) == read_only_pumas_dir
    assert ua._resolve_writable_cache_dir(read_only_pumas_dir, Path("pumas") / "YY") == user_cache
    assert ua._resolve_writable_cache_dir(read_only_pumas_dir, "other") == read_only_pumas_dir


def test_load_pumas_reads_a_cached_file_from_a_read_only_folder(read_only_pumas_dir: Path, monkeypatch):
    def _no_s3(*_args, **_kwargs):
        raise AssertionError("a cached shapefile must be read without touching S3")

    monkeypatch.setattr(ua, "_s3_sync", _no_s3)

    pumas = ua.load_pumas(state="ZZ", puma_year=2019, cache_dir=read_only_pumas_dir)

    assert pumas["PUMACE10"].to_list() == ["00100"]


def test_load_pumas_writes_to_the_user_cache_when_the_shared_folder_is_read_only(
    read_only_pumas_dir: Path, tmp_path: Path, monkeypatch
):
    user_cache = tmp_path / "user_cache"
    fetched_into: list[Path] = []

    def _fetch(state: str, puma_year: int, cache_dir: Path) -> gpd.GeoDataFrame:
        fetched_into.append(cache_dir)
        return gpd.GeoDataFrame({"PUMACE10": ["00200"]}, geometry=[box(0, 0, 1, 1)], crs="EPSG:4326")

    monkeypatch.setattr(ua, "_USER_CACHE_DIR", user_cache)
    monkeypatch.setattr(ua, "_s3_sync", lambda *_args, **_kwargs: False)
    monkeypatch.setattr(ua, "fetch_and_sync_pumas", _fetch)

    pumas = ua.load_pumas(state="YY", puma_year=2019, cache_dir=read_only_pumas_dir)

    assert fetched_into == [user_cache]
    assert (user_cache / "pumas" / "YY").is_dir()
    assert not (read_only_pumas_dir / "pumas" / "YY").exists()
    assert pumas["PUMACE10"].to_list() == ["00200"]
