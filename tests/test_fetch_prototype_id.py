"""Tests for _fetch_prototype_ids_by_electric_util function."""

import polars as pl
import pytest

from utils.cairo import _fetch_prototype_ids_by_electric_util


def test_fetch_prototype_ids_multiple_utilities() -> None:
    """Test fetching building IDs when multiple utilities are present."""
    # Create dummy data with multiple utilities
    data = {
        "bldg_id": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        "sb.electric_utility": [
            "coned",
            "coned",
            "psegli",
            "psegli",
            "psegli",
            "rge",
            "rge",
            "nimo",
            "nimo",
            "nimo",
        ],
        "sb.gas_utility": [
            "nfg",
            "nfg",
            "kedli",
            "kedli",
            "kedli",
            "rge",
            "rge",
            "nimo",
            "nimo",
            "nimo",
        ],
    }
    utility_assignment = pl.LazyFrame(data)

    # Test coned
    result_coned = _fetch_prototype_ids_by_electric_util("coned", utility_assignment)
    assert result_coned == [1, 2]

    # Test psegli
    result_psegli = _fetch_prototype_ids_by_electric_util("psegli", utility_assignment)
    assert result_psegli == [3, 4, 5]

    # Test rge
    result_rge = _fetch_prototype_ids_by_electric_util("rge", utility_assignment)
    assert result_rge == [6, 7]

    # Test nimo
    result_nimo = _fetch_prototype_ids_by_electric_util("nimo", utility_assignment)
    assert result_nimo == [8, 9, 10]
    assert all(type(bldg_id) is int for bldg_id in result_nimo)


def test_fetch_prototype_ids_empty_result_raises_error() -> None:
    """Test that ValueError is raised when no buildings are assigned to the utility."""
    data = {
        "bldg_id": [1, 2, 3],
        "sb.electric_utility": ["coned", "coned", "psegli"],
        "sb.gas_utility": ["nfg", "nfg", "kedli"],
    }
    utility_assignment = pl.LazyFrame(data)

    with pytest.raises(ValueError, match="No buildings assigned to rge"):
        _fetch_prototype_ids_by_electric_util("rge", utility_assignment)


def test_fetch_prototype_ids_missing_column_raises_error() -> None:
    """Test that ValueError is raised when sb.electric_utility column is missing."""
    data = {
        "bldg_id": [1, 2, 3],
        "sb.gas_utility": ["nfg", "nfg", "kedli"],
    }
    utility_assignment = pl.LazyFrame(data)

    with pytest.raises(ValueError, match=r"sb.electric_utility column not found"):
        _fetch_prototype_ids_by_electric_util("coned", utility_assignment)
