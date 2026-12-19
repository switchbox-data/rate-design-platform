"""Tests for the guard that stops tariff fetchers from fetching dates after today."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

from utils.data_prep.tariffs.fetch_dates import check_date_not_after_today, check_month_not_after_current

TODAY = date(2026, 12, 18)


def test_current_month_is_allowed() -> None:
    check_month_not_after_current(date(2026, 12, 1), what="--end", today=TODAY)
    check_month_not_after_current(date(2025, 1, 1), what="--end", today=TODAY)


def test_next_month_is_refused() -> None:
    with pytest.raises(ValueError, match="2027-01, after the current month"):
        check_month_not_after_current(date(2027, 1, 1), what="--end", today=TODAY)


def test_today_is_allowed_and_tomorrow_refused() -> None:
    check_date_not_after_today(TODAY, what="Effective date", today=TODAY)
    with pytest.raises(ValueError, match="2026-12-19 is after today"):
        check_date_not_after_today(date(2026, 12, 19), what="Effective date", today=TODAY)


# Each fetcher refuses a future window before it touches the network or the config.


def test_gas_rateacuity_fetch_refuses_future_window(tmp_path: Path) -> None:
    from utils.data_prep.tariffs.gas.fetch_gas_tariffs_rateacuity import fetch_gas_urdb

    with pytest.raises(ValueError, match="12-month window starting 2999-01"):
        fetch_gas_urdb(tmp_path / "missing.yaml", tmp_path, start_month=date(2999, 1, 1))


def test_monthly_rates_fetch_refuses_future_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from utils.data_prep.tariffs.electric import fetch_monthly_rates as fmr

    argv = ["x", "--utility", "pseg", "--start", "2025-01", "--end", "2999-01"]
    argv += ["--path-charge-list", str(tmp_path / "c.json"), "--output", str(tmp_path / "o.yaml")]
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(ValueError, match="--end ends in 2999-01"):
        fmr.main()


def test_genability_fetch_refuses_future_effective_date(tmp_path: Path) -> None:
    from utils.data_prep.tariffs.electric.fetch_electric_tariffs_genability import fetch_genability_tariffs

    with pytest.raises(ValueError, match="Effective date 2999-01-01 is after today"):
        fetch_genability_tariffs(tmp_path / "missing.yaml", tmp_path, "NY", date(2999, 1, 1))


def test_ugi_pgc_fetch_refuses_future_end(tmp_path: Path) -> None:
    from utils.data_prep.tariffs.gas.fetch_ugi_pgc import fetch_ugi_pgc

    with pytest.raises(ValueError, match="--end ends in 2999-01"):
        fetch_ugi_pgc("2025-01", "2999-01", tmp_path / "o.csv")
