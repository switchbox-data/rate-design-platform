"""Unit tests for shared LMI helpers in utils/post/lmi_common.py."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from utils.post.lmi_common import load_cpi_ratio


def test_load_cpi_ratio_basic(tmp_path: Path) -> None:
    """CPI ratio = cpi_target / cpi_base."""
    cpi_path = str(tmp_path / "cpi.parquet")
    pl.DataFrame({"year": [2019, 2024], "value": [255.0, 310.0]}).write_parquet(cpi_path)

    ratio = load_cpi_ratio(cpi_path, 2024, {})
    assert ratio == pytest.approx(310.0 / 255.0)


def test_load_cpi_ratio_missing_year(tmp_path: Path) -> None:
    """Raises ValueError when the requested inflation_year is absent."""
    cpi_path = str(tmp_path / "cpi.parquet")
    pl.DataFrame({"year": [2019], "value": [255.0]}).write_parquet(cpi_path)

    with pytest.raises(ValueError, match="2024"):
        load_cpi_ratio(cpi_path, 2024, {})
