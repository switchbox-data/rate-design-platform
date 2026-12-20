"""Tests for the Chesapeake Utilities county split of the Rate Acuity gas CSVs."""

import json
from pathlib import Path

import pytest

from utils.data_prep.tariffs.gas.split_chesapeake_gas_tariffs import (
    PER_THERM_RATE_NAMES,
    TAX_RATE_NAMES,
    THERMS_PER_KWH,
    split_chesapeake_tariffs,
)

_MD_GAS_DIR = Path(__file__).resolve().parents[1] / "rate_design/hp_rates/md/config/tariffs/gas"


def test_the_franchise_tax_rider_is_a_tax_and_is_not_summed() -> None:
    assert "maryland franchise tax rider" in TAX_RATE_NAMES
    assert not TAX_RATE_NAMES & PER_THERM_RATE_NAMES


def test_county_tariffs_are_the_committed_csvs_without_the_franchise_tax(tmp_path: Path) -> None:
    """The six county JSONs are what the script gives from the raw CSVs, and hold no franchise tax.

    The raw CSVs still list the Maryland Franchise Tax Rider at $0.00402 per therm.
    """
    split_chesapeake_tariffs(
        _MD_GAS_DIR / "chesapeake_utilities_res1.csv",
        _MD_GAS_DIR / "chesapeake_utilities_res2.csv",
        tmp_path,
        path_res1_phase2_csv=_MD_GAS_DIR / "chesapeake_utilities_res1_phase2.csv",
        path_res2_phase2_csv=_MD_GAS_DIR / "chesapeake_utilities_res2_phase2.csv",
    )
    written = sorted(tmp_path.glob("chesapeake_*.json"))
    assert len(written) == 6
    for path in written:
        assert json.loads(path.read_text()) == json.loads((_MD_GAS_DIR / path.name).read_text()), path.name

    # Main territory, RES-1, January 2025: non-fuel energy $1.13792 + gas sales service $0.934 per therm.
    main = json.loads((tmp_path / "chesapeake_main_res1.json").read_text())["items"][0]
    assert main["energyratestructure"][0][0]["rate"] == pytest.approx((1.13792 + 0.934) * THERMS_PER_KWH, abs=1e-6)
    assert "before tax" in main["description"]
