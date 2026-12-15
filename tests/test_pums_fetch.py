"""Tests for the PUMS state codes used to build Census download URLs."""

from __future__ import annotations

from data.census.pums.convert_pums_csv_to_parquet import PUMS_STATE_CODES


def test_pums_state_codes_are_the_50_states_and_dc() -> None:
    """Lowercase two-letter codes for the 50 states plus DC; no national 'us' file."""
    assert sorted(PUMS_STATE_CODES) == [
        "ak", "al", "ar", "az", "ca", "co", "ct", "dc", "de", "fl", "ga", "hi", "ia",
        "id", "il", "in", "ks", "ky", "la", "ma", "md", "me", "mi", "mn", "mo", "ms",
        "mt", "nc", "nd", "ne", "nh", "nj", "nm", "nv", "ny", "oh", "ok", "or", "pa",
        "ri", "sc", "sd", "tn", "tx", "ut", "va", "vt", "wa", "wi", "wv", "wy",
    ]  # fmt: skip
