"""Tests for the shared GIS cache used by the utility-assignment loaders.

Every user reads GIS inputs from the one cache in config.yaml.  A cached file in a
folder this user cannot write to is still read from there; a file that has to be
written into such a folder stops the run with an error instead of going to a
private copy somewhere else.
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


def test_require_writable_dir_checks_the_nearest_existing_folder(read_only_pumas_dir: Path):
    ua._require_writable_dir(read_only_pumas_dir / "njdep")
    with pytest.raises(PermissionError, match="pumas"):
        ua._require_writable_dir(read_only_pumas_dir / "pumas" / "YY")


def test_load_pumas_reads_a_cached_file_from_a_read_only_folder(read_only_pumas_dir: Path, monkeypatch):
    def _no_s3(*_args, **_kwargs):
        raise AssertionError("a cached shapefile must be read without touching S3")

    monkeypatch.setattr(ua, "_s3_sync", _no_s3)

    pumas = ua.load_pumas(state="ZZ", puma_year=2019, cache_dir=read_only_pumas_dir)

    assert pumas["PUMACE10"].to_list() == ["00100"]


def test_load_pumas_stops_when_the_shared_folder_is_read_only(read_only_pumas_dir: Path, monkeypatch):
    def _no_download(*_args, **_kwargs):
        raise AssertionError("nothing may be downloaded when it cannot be saved in the shared cache")

    monkeypatch.setattr(ua, "_s3_sync", _no_download)
    monkeypatch.setattr(ua, "fetch_and_sync_pumas", _no_download)

    with pytest.raises(PermissionError, match="shared cache"):
        ua.load_pumas(state="YY", puma_year=2019, cache_dir=read_only_pumas_dir)

    assert not (read_only_pumas_dir / "pumas" / "YY").exists()
