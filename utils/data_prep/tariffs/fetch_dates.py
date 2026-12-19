"""Refuse to fetch tariff rates for dates after today.

Rates for a future month are not known yet: a source either returns today's
rates under a future label or rates that may still change. Every tariff
fetcher checks its requested dates with these helpers before fetching.
"""

from __future__ import annotations

from datetime import date


def check_month_not_after_current(last_month: date, *, what: str, today: date | None = None) -> None:
    """Raise ValueError if last_month falls after the current month.

    The current month itself is allowed: its rates take effect on the 1st.
    what names the argument or window in the error message.
    """
    today = today or date.today()
    if (last_month.year, last_month.month) > (today.year, today.month):
        raise ValueError(
            f"{what} ends in {last_month:%Y-%m}, after the current month ({today:%Y-%m}). "
            "Rates for future months are not known yet; pick an earlier window."
        )


def check_date_not_after_today(day: date, *, what: str, today: date | None = None) -> None:
    """Raise ValueError if day falls after today."""
    today = today or date.today()
    if day > today:
        raise ValueError(
            f"{what} {day.isoformat()} is after today ({today.isoformat()}). "
            "Rates for future dates are not known yet; pick an earlier date."
        )
