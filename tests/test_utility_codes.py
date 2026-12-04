"""Tests for utils/utility_codes.py."""

from datetime import datetime
from pathlib import Path
from typing import cast, get_args
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from utils.types import ElectricUtility, GasUtility
from utils.utility_codes import (
    RTO_MARKET_TIMEZONES,
    UTILITIES,
    UtilityRecord,
    _validate_timezones,
    get_all_std_names,
    get_eia176_operator_id_to_std_name,
    get_eia_utility_id_to_std_name,
    get_electric_std_names,
    get_gas_std_names,
    get_ny_open_data_to_std_name,
    get_rate_acuity_utility_names,
    get_timezone,
    market_tz,
    prevailing_tz,
    standard_tz,
    standard_tz_from_iana,
    std_name_to_display_name,
)


def test_get_ny_open_data_to_std_name_returns_expected_mappings():
    """Consolidated Edison, NYSEG, etc. map to std_name."""
    mapping = get_ny_open_data_to_std_name()
    assert mapping["Consolidated Edison"] == "coned"
    assert mapping["NYS Electric and Gas"] == "nyseg"
    assert mapping["National Grid"] == "nimo"
    assert mapping["Rochester Gas and Electric"] == "rge"
    assert mapping["Central Hudson Gas and Electric"] == "cenhud"
    assert mapping["Orange and Rockland Utilities"] == "or"
    assert mapping["National Grid - NYC"] == "kedny"
    assert mapping["National Grid - Long Island"] == "kedli"


def test_get_eia_utility_id_to_std_name_ny():
    """EIA utility IDs map to expected std_names for NY."""
    mapping = get_eia_utility_id_to_std_name("NY")
    assert mapping[4226] == "coned"
    assert mapping[13573] == "nimo"  # Niagara Mohawk Power Corp.
    assert mapping[13511] == "nyseg"
    assert mapping[16183] == "rge"
    assert mapping[3249] == "cenhud"
    assert mapping[14154] == "or"


def test_get_eia176_operator_id_to_std_name_ct():
    """EIA-176 operator ids map to CT gas utilities; other states have none yet."""
    assert get_eia176_operator_id_to_std_name("ct") == {
        "17602792CT": "yankee_gas",
        "17619018CT": "ct_natural_gas",
        "17619865CT": "southern_ct_gas",
        "17610359CT": "norwich_muni",
    }
    assert get_eia176_operator_id_to_std_name("NY") == {}
    for std_name in get_eia176_operator_id_to_std_name("CT").values():
        assert std_name in get_gas_std_names()


def test_get_rate_acuity_utility_names():
    """Rate Acuity dropdown names come from utility_codes for NY and RI."""
    coned = get_rate_acuity_utility_names("NY", "coned")
    assert "Consolidated Edison Company of New York" in coned
    rie = get_rate_acuity_utility_names("RI", "rie")
    assert "The Narragansett Electric Company" in rie


def test_get_rate_acuity_utility_names_unknown_raises():
    """Unknown std_name or state raises ValueError."""
    with pytest.raises(ValueError, match="not found"):
        get_rate_acuity_utility_names("NY", "unknown_code")


def test_no_duplicate_std_names():
    """Each std_name appears exactly once in UTILITIES."""
    std_names = [u["std_name"] for u in UTILITIES]
    assert len(std_names) == len(set(std_names))


def test_eia_utility_ids_unique_per_state():
    """No EIA ID maps to multiple std_names in same state."""
    for state in ("NY", "RI"):
        ids_seen: set[int] = set()
        for u in UTILITIES:
            if u.get("state") != state:
                continue
            for eia_id in u.get("eia_utility_ids", []):
                assert eia_id not in ids_seen, f"EIA ID {eia_id} duplicated in {state}"
                ids_seen.add(eia_id)


def test_get_electric_std_names_includes_electric_utilities():
    """Electric std_names include coned, nyseg, nimo, etc."""
    electric = get_electric_std_names()
    assert "coned" in electric
    assert "nyseg" in electric
    assert "nimo" in electric
    assert "rge" in electric
    assert "rie" in electric


def test_get_gas_std_names_includes_gas_utilities():
    """Gas std_names include coned, nyseg, kedny, kedli, etc."""
    gas = get_gas_std_names()
    assert "coned" in gas
    assert "nyseg" in gas
    assert "nimo" in gas
    assert "kedny" in gas
    assert "kedli" in gas


def test_get_all_std_names_is_union():
    """get_all_std_names returns all utilities."""
    all_names = set(get_all_std_names())
    electric = set(get_electric_std_names())
    gas = set(get_gas_std_names())
    assert electric | gas <= all_names
    assert "coned" in all_names
    assert "none" in all_names


def test_get_electric_and_gas_return_tuples():
    """Functions return tuples for Literal type inference."""
    assert isinstance(get_all_std_names(), tuple)
    assert isinstance(get_electric_std_names(), tuple)
    assert isinstance(get_gas_std_names(), tuple)


def test_std_name_to_display_name():
    """Display names are human-readable."""
    assert std_name_to_display_name("coned") == "Coned"
    assert std_name_to_display_name("nyseg") == "NYSEG"
    assert std_name_to_display_name("nimo") == "National Grid"
    assert std_name_to_display_name("unknown") == "unknown"


def test_types_literal_in_sync_with_utility_codes():
    """utils.types ElectricUtility and GasUtility Literals include all from utility_codes."""
    electric_from_types = set(get_args(ElectricUtility))
    gas_from_types = set(get_args(GasUtility))
    assert set(get_electric_std_names()) <= electric_from_types, (
        f"types.ElectricUtility missing: {set(get_electric_std_names()) - electric_from_types}"
    )
    assert set(get_gas_std_names()) <= gas_from_types, (
        f"types.GasUtility missing: {set(get_gas_std_names()) - gas_from_types}"
    )


# ── Time zones ────────────────────────────────────────────────────────────────


def test_every_record_has_valid_iana_timezone():
    """Every record, gas-only included, carries a zoneinfo-resolvable IANA zone."""
    for u in UTILITIES:
        assert "timezone" in u, f"{u['std_name']} missing timezone"
        ZoneInfo(u["timezone"])


def test_current_states_are_eastern():
    """All current NY, MD, CT, RI records are America/New_York."""
    for u in UTILITIES:
        if u["state"] in {"NY", "MD", "CT", "RI"}:
            assert u["timezone"] == "America/New_York", u["std_name"]


def test_validate_timezones_rejects_bad_records():
    """Missing or invalid zones raise a ValueError naming the record."""
    bad_zone: UtilityRecord = {"std_name": "xyz", "state": "MA", "timezone": "Mars/Olympus"}
    with pytest.raises(ValueError, match=r"'xyz'.*Mars/Olympus"):
        _validate_timezones([bad_zone])
    missing = cast(UtilityRecord, {"std_name": "abc", "state": "MA"})
    with pytest.raises(ValueError, match=r"'abc'.*no 'timezone'"):
        _validate_timezones([missing])


def test_get_timezone_and_prevailing_tz():
    """get_timezone and prevailing_tz return the IANA zone; state is case-insensitive."""
    assert get_timezone("coned", "NY") == "America/New_York"
    assert prevailing_tz("coned", "ny") == "America/New_York"
    assert prevailing_tz("bge", "MD") == "America/New_York"
    assert prevailing_tz("kedny", "NY") == "America/New_York"  # gas-only


@pytest.mark.parametrize("fn", [get_timezone, prevailing_tz, standard_tz])
def test_timezone_helpers_unknown_utility_raises(fn):
    """Unknown std_name, or a known std_name in the wrong state, raises ValueError."""
    with pytest.raises(ValueError, match="not found"):
        fn("unknown_code", "NY")
    with pytest.raises(ValueError, match="not found"):
        fn("coned", "RI")


def test_standard_tz_eastern_is_literal_est():
    """Eastern utilities map to the literal 'EST' so existing indexes are unchanged."""
    assert standard_tz("coned", "NY") == "EST"
    assert standard_tz("rie", "RI") == "EST"
    assert standard_tz("bge", "MD") == "EST"


@pytest.mark.parametrize(
    ("iana", "expected"),
    [
        ("America/New_York", "EST"),
        ("America/Chicago", "Etc/GMT+6"),
        ("America/Denver", "Etc/GMT+7"),
        ("America/Phoenix", "Etc/GMT+7"),  # no DST
        ("America/Los_Angeles", "Etc/GMT+8"),
        ("Pacific/Honolulu", "Etc/GMT+10"),
        ("UTC", "Etc/GMT"),
        ("Asia/Tokyo", "Etc/GMT-9"),
    ],
)
def test_standard_tz_from_iana(iana: str, expected: str):
    """Fixed standard offset uses POSIX sign inversion (UTC-6 -> Etc/GMT+6)."""
    assert standard_tz_from_iana(iana) == expected


def test_standard_tz_from_iana_errors():
    """Non-whole-hour offsets and unknown zones raise ValueError."""
    with pytest.raises(ValueError, match="whole number of hours"):
        standard_tz_from_iana("America/St_Johns")
    with pytest.raises(ValueError, match="Unknown IANA"):
        standard_tz_from_iana("Not/AZone")


@pytest.mark.parametrize("iana", ["America/New_York", "America/Chicago", "America/Phoenix"])
def test_standard_tz_works_with_pandas_tz_localize(iana: str):
    """standard_tz strings localize a naive hourly 8760 index with no DST gaps or folds."""
    tz = standard_tz_from_iana(iana)
    idx = pd.date_range("2018-01-01", periods=8760, freq="h")
    localized = idx.tz_localize(tz)
    assert len(localized) == 8760
    assert localized.tz_localize(None).equals(idx)
    jan = localized[0].utcoffset()
    jul = localized[24 * 190].utcoffset()
    assert jan == jul == ZoneInfo(iana).utcoffset(datetime(2018, 1, 15))


def test_standard_tz_est_matches_existing_pandas_index():
    """standard_tz for Eastern reproduces the existing tz='EST' index exactly."""
    idx = pd.date_range("2018-01-01", periods=8760, freq="h")
    localized = idx.tz_localize(standard_tz("coned", "NY"))
    assert localized.equals(idx.tz_localize("EST"))
    assert str(localized.tz) == "EST"


def test_market_tz():
    """RTO keys match state.env REGION values; lookup is case-insensitive."""
    assert set(RTO_MARKET_TIMEZONES) == {"isone", "nyiso", "pjm", "miso", "ercot", "spp", "caiso"}
    assert market_tz("isone") == "America/New_York"
    assert market_tz("nyiso") == "America/New_York"
    assert market_tz("PJM") == "America/New_York"
    assert market_tz("miso") == "EST"
    assert market_tz("ercot") == "America/Chicago"
    assert market_tz("spp") == "America/Chicago"
    assert market_tz("caiso") == "America/Los_Angeles"
    for tz in RTO_MARKET_TIMEZONES.values():
        ZoneInfo(tz)
    with pytest.raises(ValueError, match="Unknown RTO"):
        market_tz("bpa")


def test_market_tz_covers_state_env_regions():
    """Every REGION in rate_design/hp_rates/<state>/state.env has a market zone."""
    root = Path(__file__).resolve().parents[1] / "rate_design" / "hp_rates"
    regions: set[str] = set()
    for env in root.glob("*/state.env"):
        for line in env.read_text().splitlines():
            if line.startswith("REGION="):
                regions.add(line.split("=", 1)[1].strip().strip('"'))
    assert regions
    for region in regions:
        market_tz(region)
