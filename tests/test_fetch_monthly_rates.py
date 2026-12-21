"""Tests for utils/data_prep/tariffs/electric/fetch_monthly_rates.py."""

from __future__ import annotations

import pytest

from utils.data_prep.tariffs.electric.fetch_monthly_rates import (
    UTILITY_EMBEDDED_REVENUE_TAXES,
    EmbeddedRevenueTax,
    _build_grouped_output,
    _charged_rate,
    _collapse_redundant_bands,
    _day_weighted_month_rate,
    _derive_charge_unit,
    _determine_rate_structure,
    _discovered_rate_fields,
    _extract_bands,
    _match_charge_slug,
    _remove_embedded_revenue_tax,
    _remove_embedded_tax,
    _season_contains_month,
    _signed_rate,
    _zero_months_from,
    apply_rate_corrections,
    load_rate_corrections,
)

MONTHS = [f"2025-{m:02d}" for m in range(1, 13)]

WINTER_H1 = {
    "name": "Winter",
    "from_month": 1,
    "from_day": 1,
    "to_month": 6,
    "to_day": 30,
}
SUMMER_H2 = {
    "name": "Summer",
    "from_month": 7,
    "from_day": 1,
    "to_month": 12,
    "to_day": 31,
}
ON_PEAK = {"type": "On-Peak", "name": "On-Peak", "from_hour": 12, "to_hour": 20}
OFF_PEAK = {"type": "Off-Peak", "name": "Off-Peak", "from_hour": 20, "to_hour": 12}

# (rate, upper_limit) pairs; upper_limit None means the unbounded top band.
BandPairs = list[tuple[float, float | None]]


def _all_months(value: float) -> dict[str, float]:
    """A monthly_rates dict with the same value in every month.

    Genability resolves a rate for every queried month even outside its own
    season, which is what makes season-aware merging necessary.
    """
    return dict.fromkeys(MONTHS, value)


def _bands(pairs: BandPairs) -> list[dict]:
    return [{"upper_limit": upper, "monthly_rates": _all_months(rate)} for rate, upper in pairs]


def _entry(
    rate_name: str,
    master_charge: str,
    decision: str,
    value: float,
    *,
    band_pairs: BandPairs | None = None,
    season: dict | None = None,
    tou: dict | None = None,
) -> dict:
    return {
        "tariff_rate_id": abs(hash(rate_name)) % 100_000,
        "master_charge": master_charge,
        "rate_name": rate_name,
        "decision": decision,
        "charge_unit": "$/kWh",
        "monthly_rates": _all_months(value),
        "band_monthly_rates": _bands(band_pairs) if band_pairs else None,
        "season_meta": season,
        "tou_meta": tou,
    }


class TestSignedRate:
    """_signed_rate negates positive rateAmount when isCredit is true."""

    def test_normal_positive(self):
        assert _signed_rate({"rateAmount": 0.05}) == 0.05

    def test_normal_negative(self):
        assert _signed_rate({"rateAmount": -0.02}) == -0.02

    def test_credit_positive_negated(self):
        assert _signed_rate({"rateAmount": 0.00274, "isCredit": True}) == -0.00274

    def test_credit_already_negative_unchanged(self):
        assert _signed_rate({"rateAmount": -0.02, "isCredit": True}) == -0.02

    def test_credit_zero_unchanged(self):
        assert _signed_rate({"rateAmount": 0.0, "isCredit": True}) == 0.0

    def test_credit_false_unchanged(self):
        assert _signed_rate({"rateAmount": 0.05, "isCredit": False}) == 0.05

    def test_none_amount(self):
        assert _signed_rate({"rateAmount": None}) is None

    def test_missing_amount(self):
        assert _signed_rate({}) is None


class TestDiscoveredRateFields:
    """Discovery records the unit a charge is priced in and what it charges per unit."""

    def test_quantity_charge_is_a_percentage_only_when_the_band_says_so(self):
        assert _derive_charge_unit("QUANTITY", "MONTHLY", "PERCENTAGE", None) == "%"

    def test_quantity_charge_per_kw_of_solar_is_not_a_percentage(self):
        # New York's Customer Benefit Contribution: $/kW of installed solar capacity.
        assert _derive_charge_unit("QUANTITY", "MONTHLY", "COST_PER_UNIT", "systemSize") == "$/kW"

    def test_quantity_charge_with_an_unknown_key_is_unknown(self):
        assert _derive_charge_unit("QUANTITY", "MONTHLY", "COST_PER_UNIT", "somethingElse") == "unknown"
        assert _derive_charge_unit("QUANTITY", "MONTHLY") == "unknown"

    def test_other_charge_types_do_not_depend_on_the_rate_unit(self):
        assert _derive_charge_unit("CONSUMPTION_BASED", "MONTHLY", "COST_PER_UNIT", None) == "$/kWh"
        assert _derive_charge_unit("FIXED_PRICE", "DAILY") == "$/day"
        assert _derive_charge_unit("FIXED_PRICE", "MONTHLY") == "$/month"

    def test_calculation_factor_scales_the_rate(self):
        # Pepco's "Customer Charge Component - Gross Receipts Tax": 2.0408% of the $8.44 charge.
        band = {"rateAmount": 8.44, "rateUnit": "COST_PER_UNIT", "calculationFactor": 0.020408}
        assert _charged_rate(band) == pytest.approx(0.17224352)
        fields = _discovered_rate_fields({"chargeType": "FIXED_PRICE", "chargePeriod": "MONTHLY", "rateBands": [band]})
        assert fields == {"charge_unit": "$/month", "sample_rate": 0.17224352, "calculation_factor": 0.020408}

    def test_no_factor_leaves_the_rate_and_adds_no_field(self):
        band = {"rateAmount": 1.84, "rateUnit": "COST_PER_UNIT", "calculationFactor": 1.0}
        fields = _discovered_rate_fields({"chargeType": "QUANTITY", "quantityKey": "systemSize", "rateBands": [band]})
        assert fields == {"charge_unit": "$/kW", "sample_rate": 1.84}

    def test_factor_keeps_the_credit_sign(self):
        assert _charged_rate({"rateAmount": 2.0, "isCredit": True, "calculationFactor": 0.5}) == -1.0

    def test_rate_without_bands(self):
        fields = _discovered_rate_fields({"chargeType": "CONSUMPTION_BASED", "rateBands": []})
        assert fields == {"charge_unit": "$/kWh", "sample_rate": None}


class TestExtractBands:
    """_extract_bands applies _signed_rate to each band."""

    def test_credit_band_negated(self):
        rate = {
            "rateBands": [
                {
                    "rateAmount": 0.00274,
                    "isCredit": True,
                    "consumptionUpperLimit": None,
                    "rateSequenceNumber": 1,
                }
            ]
        }
        bands = _extract_bands(rate)
        assert len(bands) == 1
        assert bands[0]["rateAmount"] == -0.00274

    def test_normal_band_unchanged(self):
        rate = {
            "rateBands": [
                {
                    "rateAmount": 0.05,
                    "isCredit": False,
                    "consumptionUpperLimit": 250,
                    "rateSequenceNumber": 1,
                },
                {
                    "rateAmount": 0.07,
                    "consumptionUpperLimit": None,
                    "rateSequenceNumber": 2,
                },
            ]
        }
        bands = _extract_bands(rate)
        assert bands[0]["rateAmount"] == 0.05
        assert bands[1]["rateAmount"] == 0.07
        assert bands[0]["consumptionUpperLimit"] == 250


class TestSeasonContainsMonth:
    """_season_contains_month handles normal and year-wrapping windows."""

    def test_normal_window_inside(self):
        assert _season_contains_month(WINTER_H1, 3) is True

    def test_normal_window_outside(self):
        assert _season_contains_month(WINTER_H1, 9) is False

    def test_normal_window_boundaries_inclusive(self):
        assert _season_contains_month(SUMMER_H2, 7) is True
        assert _season_contains_month(SUMMER_H2, 12) is True

    def test_wrapping_window(self):
        winter_wrap = {"name": "Winter", "from_month": 10, "to_month": 5}
        assert _season_contains_month(winter_wrap, 12) is True
        assert _season_contains_month(winter_wrap, 2) is True
        assert _season_contains_month(winter_wrap, 7) is False

    def test_missing_bounds_matches_all(self):
        assert _season_contains_month({"name": "X"}, 6) is True


class TestCollapseRedundantBands:
    """Duplicate bands collapse only when no entry has real tier variation."""

    def test_uniform_bands_collapse(self):
        # CT Rate 1 generation: 5 bands, all the same rate.
        entry = _entry(
            "Generation Service Charge (Jan - June)",
            "Supply commodity (bundled)",
            "add_to_srr",
            0.1129,
            band_pairs=[
                (0.1129, None),
                (0.1129, 800.0),
                (0.1129, None),
                (0.1129, 800.0),
                (0.1129, None),
            ],
            season=WINTER_H1,
        )
        _collapse_redundant_bands([entry])
        assert len(entry["band_monthly_rates"]) == 1
        assert entry["band_monthly_rates"][0]["upper_limit"] is None

    def test_real_tiers_veto_collapse_for_whole_group(self):
        # ConEd: summer varies across the 250 kWh boundary, winter does not.
        # The varying sibling proves the tier structure is real, so neither
        # entry may be collapsed.
        summer = _entry(
            "Summer Rate",
            "Core Delivery Rate",
            "already_in_drr",
            0.16107,
            band_pairs=[(0.16107, 250.0), (0.18518, None)],
            season=SUMMER_H2,
        )
        winter = _entry(
            "Winter Rate",
            "Core Delivery Rate",
            "already_in_drr",
            0.16107,
            band_pairs=[(0.16107, 250.0), (0.16107, None)],
            season=WINTER_H1,
        )
        _collapse_redundant_bands([summer, winter])
        assert len(summer["band_monthly_rates"]) == 2
        assert len(winter["band_monthly_rates"]) == 2

    def test_collapse_is_idempotent(self):
        entry = _entry(
            "X",
            "X",
            "add_to_srr",
            0.5,
            band_pairs=[(0.5, None), (0.5, 800.0)],
            season=WINTER_H1,
        )
        _collapse_redundant_bands([entry])
        _collapse_redundant_bands([entry])
        assert len(entry["band_monthly_rates"]) == 1


class TestDetermineRateStructure:
    """Only surviving multi-band entries make a seasonal group tiered."""

    def test_real_tiers_are_seasonal_tiered(self):
        entries = [
            _entry(
                "Summer Rate",
                "Core Delivery Rate",
                "already_in_drr",
                0.16107,
                band_pairs=[(0.16107, 250.0), (0.18518, None)],
                season=SUMMER_H2,
            )
        ]
        assert _determine_rate_structure(entries) == "seasonal_tiered"

    def test_seasonal_without_real_tiers_is_flat(self):
        entries = [
            _entry(
                "GSC",
                "Supply commodity (bundled)",
                "add_to_srr",
                0.1129,
                band_pairs=[(0.1129, None)],
                season=WINTER_H1,
            )
        ]
        assert _determine_rate_structure(entries) == "flat"

    def test_any_tou_wins(self):
        entries = [_entry("GSC On", "Supply commodity (bundled)", "add_to_srr", 0.15, tou=ON_PEAK)]
        assert _determine_rate_structure(entries) == "seasonal_tou"


class TestSeasonalFlatMerge:
    """Seasonal alternatives are selected per month, not summed together."""

    def _ct_rate1_supply(self) -> dict:
        uniform: BandPairs = [(0.1129, None), (0.1129, 800.0), (0.1129, None)]
        uniform_summer: BandPairs = [
            (0.09115, None),
            (0.09115, 800.0),
            (0.09115, None),
        ]
        fmcc_winter: BandPairs = [(-0.001, None), (-0.001, 800.0), (-0.001, None)]
        fmcc_summer: BandPairs = [(-0.0012, None), (-0.0012, 800.0), (-0.0012, None)]
        charges = {
            "a": _entry(
                "Generation Service Charge (Jan - June)",
                "Supply commodity (bundled)",
                "add_to_srr",
                0.1129,
                band_pairs=uniform,
                season=WINTER_H1,
            ),
            "b": _entry(
                "FMCC Generation Charge (Jan - June)",
                "Supply commodity (bundled)",
                "add_to_srr",
                -0.001,
                band_pairs=fmcc_winter,
                season=WINTER_H1,
            ),
            "c": _entry(
                "Generation Service Charge (July - Dec)",
                "Supply commodity (bundled)",
                "add_to_srr",
                0.09115,
                band_pairs=uniform_summer,
                season=SUMMER_H2,
            ),
            "d": _entry(
                "FMCC Generation Charge (July - Dec)",
                "Supply commodity (bundled)",
                "add_to_srr",
                -0.0012,
                band_pairs=fmcc_summer,
                season=SUMMER_H2,
            ),
        }
        return _build_grouped_output("ct_eversource", 614, "2025-01", "2025-12", charges, {})

    def test_structure_is_flat(self):
        out = self._ct_rate1_supply()
        assert out["add_to_srr"]["rate_structure"] == "flat"

    def test_monthly_rates_are_month_keyed(self):
        out = self._ct_rate1_supply()
        charge = out["add_to_srr"]["charges"]["supply_commodity_bundled"]
        assert set(charge["monthly_rates"]) == set(MONTHS)

    def test_in_season_components_sum(self):
        out = self._ct_rate1_supply()
        rates = out["add_to_srr"]["charges"]["supply_commodity_bundled"]["monthly_rates"]
        # Jan-Jun: winter GSC + winter FMCC
        assert rates["2025-01"] == pytest.approx(0.1129 - 0.001)
        assert rates["2025-06"] == pytest.approx(0.1129 - 0.001)
        # Jul-Dec: summer GSC + summer FMCC
        assert rates["2025-07"] == pytest.approx(0.09115 - 0.0012)
        assert rates["2025-12"] == pytest.approx(0.09115 - 0.0012)

    def test_single_season_still_sums(self):
        charges = {
            "a": _entry("GSC", "Supply commodity (bundled)", "add_to_srr", 0.1129),
            "b": _entry("FMCC", "Supply commodity (bundled)", "add_to_srr", -0.001),
        }
        out = _build_grouped_output("ct_eversource_elecheat", 616, "2025-01", "2025-12", charges, {})
        rates = out["add_to_srr"]["charges"]["supply_commodity_bundled"]["monthly_rates"]
        assert rates["2025-01"] == pytest.approx(0.1129 - 0.001)


class TestSeasonalTieredMerge:
    """Real tiered structures keep their boundaries and sum within a season."""

    def _coned(self, winter_first: bool) -> dict:
        summer = _entry(
            "Summer Rate",
            "Core Delivery Rate",
            "already_in_drr",
            0.16107,
            band_pairs=[(0.16107, 250.0), (0.18518, None)],
            season=SUMMER_H2,
        )
        winter = _entry(
            "Winter Rate",
            "Core Delivery Rate",
            "already_in_drr",
            0.16107,
            band_pairs=[(0.16107, 250.0), (0.16107, None)],
            season=WINTER_H1,
        )
        ordered = [winter, summer] if winter_first else [summer, winter]
        charges = {f"e{i}": e for i, e in enumerate(ordered)}
        return _build_grouped_output("coned", 809, "2025-01", "2025-12", charges, {})

    def test_tier_boundaries_survive_regardless_of_entry_order(self):
        for winter_first in (False, True):
            out = self._coned(winter_first)
            tiers = out["already_in_drr"]["charges"]["core_delivery_rate"]["tiers"]
            assert [t["upper_limit_kwh"] for t in tiers] == [250.0, None]

    def test_per_season_tier_rates_preserved(self):
        out = self._coned(winter_first=False)
        tiers = out["already_in_drr"]["charges"]["core_delivery_rate"]["tiers"]
        assert tiers[1]["monthly_rates"]["summer"]["2025-01"] == pytest.approx(0.18518)
        assert tiers[1]["monthly_rates"]["winter"]["2025-01"] == pytest.approx(0.16107)

    def test_same_season_entries_are_summed(self):
        # Two additive components both tagged winter with real tiers.
        gsc = _entry(
            "GSC",
            "Supply commodity (bundled)",
            "add_to_srr",
            0.1129,
            band_pairs=[(0.1129, 800.0), (0.20, None)],
            season=WINTER_H1,
        )
        fmcc = _entry(
            "FMCC",
            "Supply commodity (bundled)",
            "add_to_srr",
            -0.001,
            band_pairs=[(-0.001, 800.0), (-0.002, None)],
            season=WINTER_H1,
        )
        charges = {"a": gsc, "b": fmcc}
        out = _build_grouped_output("x", 1, "2025-01", "2025-12", charges, {})
        tiers = out["add_to_srr"]["charges"]["supply_commodity_bundled"]["tiers"]
        assert tiers[0]["monthly_rates"]["winter"]["2025-01"] == pytest.approx(0.1129 - 0.001)
        assert tiers[1]["monthly_rates"]["winter"]["2025-01"] == pytest.approx(0.20 - 0.002)


class TestSeasonalTouMerge:
    """Non-TOU components broadcast into every TOU slot."""

    def _ct_rate7_supply(self) -> dict:
        charges = {
            "a": _entry(
                "Generation Service Charge On-Peak",
                "Supply commodity (bundled)",
                "add_to_srr",
                0.15396,
                tou=ON_PEAK,
            ),
            "b": _entry(
                "Generation Service Charge Off-Peak",
                "Supply commodity (bundled)",
                "add_to_srr",
                0.11096,
                tou=OFF_PEAK,
            ),
            "c": _entry(
                "FMCC Generation Charge",
                "Supply commodity (bundled)",
                "add_to_srr",
                -0.001,
            ),
        }
        return _build_grouped_output("ct_eversource_tou", 615, "2025-01", "2025-12", charges, {})

    def test_no_phantom_all_slot(self):
        out = self._ct_rate7_supply()
        rates = out["add_to_srr"]["charges"]["supply_commodity_bundled"]["monthly_rates"]
        assert "all" not in rates
        assert set(rates) == {"all_on_peak", "all_off_peak"}

    def test_non_tou_component_added_to_each_slot(self):
        out = self._ct_rate7_supply()
        rates = out["add_to_srr"]["charges"]["supply_commodity_bundled"]["monthly_rates"]
        assert rates["all_on_peak"]["2025-01"] == pytest.approx(0.15396 - 0.001)
        assert rates["all_off_peak"]["2025-01"] == pytest.approx(0.11096 - 0.001)

    def test_distinct_tou_slots_are_not_cross_added(self):
        # PSEGLI shape: four season x TOU slots, each its own rate.
        charges = {
            "a": _entry(
                "S On",
                "Core Delivery Rate",
                "already_in_drr",
                0.20,
                season=SUMMER_H2,
                tou=ON_PEAK,
            ),
            "b": _entry(
                "S Off",
                "Core Delivery Rate",
                "already_in_drr",
                0.10,
                season=SUMMER_H2,
                tou=OFF_PEAK,
            ),
            "c": _entry(
                "W On",
                "Core Delivery Rate",
                "already_in_drr",
                0.18,
                season=WINTER_H1,
                tou=ON_PEAK,
            ),
            "d": _entry(
                "W Off",
                "Core Delivery Rate",
                "already_in_drr",
                0.09,
                season=WINTER_H1,
                tou=OFF_PEAK,
            ),
        }
        out = _build_grouped_output("psegli", 1, "2025-01", "2025-12", charges, {})
        rates = out["already_in_drr"]["charges"]["core_delivery_rate"]["monthly_rates"]
        assert set(rates) == {
            "summer_on_peak",
            "summer_off_peak",
            "winter_on_peak",
            "winter_off_peak",
        }
        assert rates["summer_on_peak"]["2025-01"] == pytest.approx(0.20)
        assert rates["winter_off_peak"]["2025-01"] == pytest.approx(0.09)


class TestMatchChargeSlug:
    """Excluded rider rates must not borrow an active base rate's slug by name."""

    @staticmethod
    def _match(trid: int, info: dict, excluded: set[int]) -> str | None:
        return _match_charge_slug(
            trid,
            info,
            {100: "customer_charge"},
            excluded,
            {"empowerKey": "empower_maryland_charge", "transmissionServiceChargeR": "transmission_rate_adjustment"},
            {"customer charge": "customer_charge"},
        )

    def test_trid_match(self):
        assert self._match(100, {"rateName": "Customer Charge"}, set()) == "customer_charge"

    def test_excluded_rider_with_same_name_is_unmatched(self):
        assert self._match(200, {"rateName": "Customer Charge"}, {200}) is None

    def test_unclassified_new_trid_falls_back_to_name(self):
        assert self._match(300, {"rateName": "Customer Charge"}, set()) == "customer_charge"

    def test_variable_rate_key_fallback(self):
        assert self._match(400, {"rateName": "x", "variableRateKey": "empowerKey"}, set()) == "empower_maryland_charge"

    def test_missing_rate_name_is_unmatched(self):
        assert self._match(600, {"rateName": None}, set()) is None

    def test_excluded_rate_with_same_variable_rate_key_is_unmatched(self):
        # Pepco: the excluded GRT transmission component (20264621) shares
        # transmissionServiceChargeR with the active Transmission Charge (20264620).
        info = {
            "rateName": "Transmission Charge Component - Gross Receipts Tax",
            "variableRateKey": "transmissionServiceChargeR",
        }
        assert self._match(500, info, {500}) is None


class TestRiderFallbackAcrossVersions:
    """A charge list spanning tariff versions must not double-count a rider.

    PSE&G's COVID-19 Cost Recovery Charge has one tariffRateId per rider
    version. Once the base tariff resolves the new version's rate, the old
    version's rider is still "unresolved", and fetching it returns the current
    rate again. Both land under one master_charge and would be summed.
    """

    @staticmethod
    def _run(tmp_path, monkeypatch, base_resolves_new: bool) -> float:
        import json
        import sys

        import yaml

        from utils.data_prep.tariffs.electric import fetch_monthly_rates as fmr

        entry = {
            "decision": "add_to_drr",
            "master_charge": "COVID-19 Cost Recovery Charge",
            "rate_name": "COVID-19 Cost Recovery charge including SUT",
            "charge_unit": "$/kWh",
        }
        charge_list = {
            "1": {**entry, "rider_tariff_id": 10},  # old rider version
            "2": {**entry, "rider_tariff_id": 20},  # new rider version
        }
        path_charges = tmp_path / "charges.json"
        path_charges.write_text(json.dumps(charge_list))
        path_out = tmp_path / "out.yaml"

        def rate(amount: float) -> dict:
            return {
                "rateName": entry["rate_name"],
                "chargeType": "CONSUMPTION_BASED",
                "variableRateKey": None,
                "season": None,
                "timeOfUse": None,
                "rateBands": [],
                "entries": [{"rateAmount": amount, "fromDateTime": "", "toDateTime": ""}],
            }

        def fake_fetch(_base_url, _auth, tariff_id, _from_dt):
            if tariff_id == fmr.UTILITY_MASTER_TARIFF_IDS["pseg"]:
                if base_resolves_new:
                    return {2: rate(0.000429)}, {10}
                return {}, {10}
            return {99: rate(0.000429)}, set()

        monkeypatch.setenv("ARCADIA_APP_ID", "x")
        monkeypatch.setenv("ARCADIA_APP_KEY", "y")
        monkeypatch.setattr(fmr, "_fetch_tariff_rates", fake_fetch)
        monkeypatch.setattr(fmr, "UTILITY_EMBEDDED_SALES_TAX_RATES", {})
        monkeypatch.setattr(fmr.time, "sleep", lambda _s: None)
        argv = ["x", "--utility", "pseg", "--start", "2026-06", "--end", "2026-06"]
        argv += ["--path-charge-list", str(path_charges), "--output", str(path_out)]
        monkeypatch.setattr(sys, "argv", argv)
        fmr.main()
        out = yaml.safe_load(path_out.read_text())
        return out["add_to_drr"]["charges"]["covid_19_cost_recovery_charge"]["monthly_rates"]["2026-06"]

    def test_base_resolved_version_is_not_refetched(self, tmp_path, monkeypatch):
        assert self._run(tmp_path, monkeypatch, base_resolves_new=True) == pytest.approx(0.000429)

    def test_fallback_still_fills_when_base_resolves_nothing(self, tmp_path, monkeypatch):
        assert self._run(tmp_path, monkeypatch, base_resolves_new=False) == pytest.approx(0.000429)


class TestEmbeddedSalesTax:
    """PSE&G's Arcadia rates include New Jersey Sales and Use Tax (6.625%).

    Expected values are the pre-tax and with-tax figures printed side by side
    in PSE&G Tariff B.P.U.N.J. No. 17 (effective October 1, 2026).
    """

    SUT = 0.06625

    @pytest.mark.parametrize(
        ("with_tax", "unit", "pre_tax"),
        [
            (6.00, "$/month", 5.63),  # Service Charge, Sheet 93
            (-30.00, "$/month", -28.14),  # Capacity Cost Deferral credit, Sheet 68
            (10.00, "$/month", 9.38),  # Capacity Cost Deferral recovery, Sheet 68
            (0.048706, "$/kWh", 0.045680),  # Distribution, October-May, Sheet 93
            (0.087934, "$/kWh", 0.082470),  # Distribution, summer over 600 kWh, Sheet 93
            (0.129120, "$/kWh", 0.121097),  # BGS energy, October-May, Sheet 75
            (0.068806, "$/kWh", 0.064531),  # BGS transmission, Sheet 76
            (0.010443, "$/kWh", 0.009794),  # Societal Benefits Charge, Sheet 57
            (-0.004265, "$/kWh", -0.004000),  # ZEC return of excess collections, Sheet 61
            (-0.000065, "$/kWh", -0.000061),  # Non-utility Generation Charge, Sheet 60
            (0.0, "$/kWh", 0.0),
        ],
    )
    def test_recovers_the_tariff_pre_tax_rate(self, with_tax, unit, pre_tax):
        assert _remove_embedded_tax(with_tax, self.SUT, unit) == pre_tax

    def test_unknown_unit_is_not_rounded_to_tariff_precision(self):
        assert _remove_embedded_tax(1.0, self.SUT, "$/day") == pytest.approx(1 / 1.06625, abs=1e-10)

    @staticmethod
    def _run(tmp_path, monkeypatch, tax_rates: dict[str, float] | None) -> dict:
        import json
        import sys

        import yaml

        from utils.data_prep.tariffs.electric import fetch_monthly_rates as fmr

        name_dist = "Distribution Charges (including SUT)"
        name_sbc = "Societal Benefits Charge including SUT"
        name_service = "Service Charge"
        charge_list = {
            "1": {
                "decision": "already_in_drr",
                "master_charge": "Core Delivery Rate",
                "rate_name": name_dist,
                "charge_unit": "$/kWh",
                "is_tiered": True,
                "rate_bands": [{"upper_limit": 600.0}, {"upper_limit": None}],
                "season": {"name": "Summer", "from_month": 6, "from_day": 1, "to_month": 9, "to_day": 30},
            },
            "2": {
                "decision": "add_to_drr",
                "master_charge": "Societal Benefits Charge",
                "rate_name": name_sbc,
                "charge_unit": "$/kWh",
            },
            "3": {
                "decision": "already_in_drr",
                "master_charge": "Customer Charge",
                "rate_name": name_service,
                "charge_unit": "$/month",
                "charge_type": "FIXED_PRICE",
            },
        }
        path_charges = tmp_path / "charges.json"
        path_charges.write_text(json.dumps(charge_list))
        path_out = tmp_path / "out.yaml"

        def rate(name: str, charge_type: str, amounts: list[tuple[float, float | None]]) -> dict:
            bands = [{"rateAmount": a, "consumptionUpperLimit": u} for a, u in amounts]
            return {
                "rateName": name,
                "chargeType": charge_type,
                "variableRateKey": None,
                "season": None,
                "timeOfUse": None,
                "rateBands": bands if len(bands) > 1 else [],
                "entries": [{"rateAmount": amounts[0][0], "fromDateTime": "", "toDateTime": ""}],
            }

        def fake_fetch(_base_url, _auth, _tariff_id, _from_dt):
            return {
                1: rate(name_dist, "CONSUMPTION_BASED", [(0.083859, 600.0), (0.087934, None)]),
                2: rate(name_sbc, "CONSUMPTION_BASED", [(0.010443, None)]),
                3: rate(name_service, "FIXED_PRICE", [(6.00, None)]),
            }, set()

        monkeypatch.setenv("ARCADIA_APP_ID", "x")
        monkeypatch.setenv("ARCADIA_APP_KEY", "y")
        monkeypatch.setattr(fmr, "_fetch_tariff_rates", fake_fetch)
        if tax_rates is not None:
            monkeypatch.setattr(fmr, "UTILITY_EMBEDDED_SALES_TAX_RATES", tax_rates)
        monkeypatch.setattr(fmr.time, "sleep", lambda _s: None)
        argv = ["x", "--utility", "pseg", "--start", "2026-10", "--end", "2026-10"]
        argv += ["--path-charge-list", str(path_charges), "--output", str(path_out)]
        monkeypatch.setattr(sys, "argv", argv)
        fmr.main()
        return yaml.safe_load(path_out.read_text())

    def test_pseg_output_is_pre_tax(self, tmp_path, monkeypatch):
        out = self._run(tmp_path, monkeypatch, tax_rates=None)
        assert out["embedded_sales_tax_removed"] == 0.06625
        assert out["add_to_drr"]["charges"]["societal_benefits_charge"]["monthly_rates"]["2026-10"] == 0.009794
        base = out["already_in_drr"]["charges"]
        assert base["customer_charge"]["monthly_rates"]["2026-10"] == 5.63
        tiers = base["core_delivery_rate"]["tiers"]
        assert [t["monthly_rates"]["summer"]["2026-10"] for t in tiers] == [0.078649, 0.082470]

    def test_utility_without_embedded_tax_is_unchanged(self, tmp_path, monkeypatch):
        out = self._run(tmp_path, monkeypatch, tax_rates={})
        assert "embedded_sales_tax_removed" not in out
        assert out["add_to_drr"]["charges"]["societal_benefits_charge"]["monthly_rates"]["2026-10"] == 0.010443
        assert out["already_in_drr"]["charges"]["customer_charge"]["monthly_rates"]["2026-10"] == 6.00


class TestEmbeddedRevenueTax:
    """A tax on the utility's revenue inside some rates (BGE: Maryland's 2% of gross receipts)."""

    def test_before_tax_rate_is_the_rate_less_the_tax_share(self):
        # Pepco bills the same tax as a 2.0408% line on the before-tax charge:
        # 9.80 * (1 + 0.02 / 0.98) = 10.00.
        assert _remove_embedded_revenue_tax(10.00, 0.02) == 9.8
        # Connecticut's exhibit prints both sides: $12.36 with the 6.8% tax, $11.52 before.
        assert round(_remove_embedded_revenue_tax(12.36, 0.068), 2) == 11.52
        assert _remove_embedded_revenue_tax(0.04859, 0.02) == 0.0476182
        assert _remove_embedded_revenue_tax(0.0, 0.02) == 0.0

    def test_bge_lists_the_charges_with_a_filed_source(self):
        bge = UTILITY_EMBEDDED_REVENUE_TAXES["bge"]
        assert bge.rate == 0.02
        assert bge.charges == {"customer_charge", "core_delivery_rate", "transmission_rate_adjustment"}

    @pytest.mark.parametrize("utility", ["ct_eversource", "ct_eversource_elecheat", "ct_eversource_tou"])
    def test_ct_eversource_lists_the_charges_the_rate_exhibit_adjusts(self, utility):
        # Exhibit CLP-RATES-2: a GET adjustment on the customer charge and distribution only;
        # Exh 2.1 also takes GET out of Electric System Improvements revenue.
        get = UTILITY_EMBEDDED_REVENUE_TAXES[utility]
        assert get.rate == 0.068
        assert get.charges == {"customer_charge", "core_delivery_rate", "electric_system_improvements_esi"}

    def test_only_listed_charges_change(self, tmp_path, monkeypatch):
        from utils.data_prep.tariffs.electric import fetch_monthly_rates as fmr

        monkeypatch.setattr(
            fmr,
            "UTILITY_EMBEDDED_REVENUE_TAXES",
            {"pseg": EmbeddedRevenueTax(rate=0.02, charges=frozenset({"customer_charge", "core_delivery_rate"}))},
        )
        out = TestEmbeddedSalesTax._run(tmp_path, monkeypatch, tax_rates={})
        assert out["embedded_revenue_tax_removed"] == {
            "rate": 0.02,
            "charges": ["core_delivery_rate", "customer_charge"],
        }
        base = out["already_in_drr"]["charges"]
        assert base["customer_charge"]["monthly_rates"]["2026-10"] == 5.88
        tiers = base["core_delivery_rate"]["tiers"]
        assert [t["monthly_rates"]["summer"]["2026-10"] for t in tiers] == [0.08218182, 0.08617532]
        # Not listed, so left as fetched.
        assert out["add_to_drr"]["charges"]["societal_benefits_charge"]["monthly_rates"]["2026-10"] == 0.010443

    def test_listed_charge_missing_from_the_charge_list_fails(self, tmp_path, monkeypatch):
        from utils.data_prep.tariffs.electric import fetch_monthly_rates as fmr

        monkeypatch.setattr(
            fmr,
            "UTILITY_EMBEDDED_REVENUE_TAXES",
            {"pseg": EmbeddedRevenueTax(rate=0.02, charges=frozenset({"transmission_rate_adjustment"}))},
        )
        with pytest.raises(SystemExit, match="transmission_rate_adjustment"):
            TestEmbeddedSalesTax._run(tmp_path, monkeypatch, tax_rates={})

    def test_utility_not_listed_has_no_note(self, tmp_path, monkeypatch):
        out = TestEmbeddedSalesTax._run(tmp_path, monkeypatch, tax_rates={})
        assert "embedded_revenue_tax_removed" not in out


class TestExcludeFrom:
    """A charge list entry's ``exclude_from`` zeroes its months from that date."""

    def test_zero_months_from(self):
        rates = {"2026-04": 0.0, "2026-05": 0.004, "2026-06": -0.004, "2026-07": -0.004}
        _zero_months_from(rates, "2026-06")
        assert rates == {"2026-04": 0.0, "2026-05": 0.004, "2026-06": 0.0, "2026-07": 0.0}

    def test_main_zeroes_refund_months_and_keeps_earlier_ones(self, tmp_path, monkeypatch):
        import json
        import sys

        import yaml

        from utils.data_prep.tariffs.electric import fetch_monthly_rates as fmr

        name = "Zero Emission Certificate Recovery Charge"
        charge_list = {
            "1": {
                "decision": "add_to_drr",
                "master_charge": name,
                "rate_name": name,
                "charge_unit": "$/kWh",
                "exclude_from": "2026-06",
                "exclude_from_reason": "refund of past collections",
            }
        }
        path_charges = tmp_path / "charges.json"
        path_charges.write_text(json.dumps(charge_list))
        path_out = tmp_path / "out.yaml"

        def fake_fetch(_base_url, _auth, _tariff_id, from_dt):
            amount = 0.004 if from_dt < "2026-06" else -0.004
            rate = {
                "rateName": name,
                "chargeType": "CONSUMPTION_BASED",
                "variableRateKey": None,
                "season": None,
                "timeOfUse": None,
                "rateBands": [],
                "entries": [{"rateAmount": amount, "fromDateTime": "", "toDateTime": ""}],
            }
            return {1: rate}, set()

        monkeypatch.setenv("ARCADIA_APP_ID", "x")
        monkeypatch.setenv("ARCADIA_APP_KEY", "y")
        monkeypatch.setattr(fmr, "_fetch_tariff_rates", fake_fetch)
        monkeypatch.setattr(fmr, "UTILITY_EMBEDDED_SALES_TAX_RATES", {})
        monkeypatch.setattr(fmr.time, "sleep", lambda _s: None)
        argv = ["x", "--utility", "pseg", "--start", "2026-05", "--end", "2026-07"]
        argv += ["--path-charge-list", str(path_charges), "--output", str(path_out)]
        monkeypatch.setattr(sys, "argv", argv)
        fmr.main()
        out = yaml.safe_load(path_out.read_text())
        rates = out["add_to_drr"]["charges"]["zero_emission_certificate_recovery_charge"]["monthly_rates"]
        assert rates == {"2026-05": 0.004, "2026-06": 0.0, "2026-07": 0.0}


class TestRateCorrections:
    """A rate corrections file replaces Arcadia's rate for a charge in one month."""

    @staticmethod
    def _out(rates: dict[str, float]) -> dict:
        charge = {"charge_unit": "$/kWh", "monthly_rates": dict(rates)}
        return {
            "utility": "pseg",
            "add_to_drr": {"rate_structure": "flat", "charges": {"transmission": charge}},
            "add_to_srr": {"rate_structure": "flat", "charges": {}},
            "already_in_drr": {"rate_structure": "flat", "charges": {}},
        }

    @staticmethod
    def _correction(month: str, arcadia_rate: float, segments: list[tuple[str, float]]) -> dict:
        return {
            "charge": "transmission",
            "month": month,
            "arcadia_rate": arcadia_rate,
            "rate_segments": [{"from": d, "rate": r} for d, r in segments],
            "reason": "Arcadia starts the new rate a month late",
            "sources": [{"document": "Tariff", "sheet": "76", "url": "https://example.org"}],
        }

    def test_one_rate_for_the_whole_month(self):
        assert _day_weighted_month_rate("2025-05", [{"from": "2025-05-01", "rate": 0.061784}]) == 0.061784

    def test_mid_month_change_is_day_weighted(self):
        # PSE&G September 2025: 14 days at the old rate, 16 at the new one.
        segments = [{"from": "2025-09-01", "rate": 0.061784}, {"from": "2025-09-15", "rate": 0.060016}]
        expected = (14 * 0.061784 + 16 * 0.060016) / 30
        assert _day_weighted_month_rate("2025-09", segments) == pytest.approx(expected)

    def test_dates_from_unquoted_yaml(self):
        import datetime

        segments = [{"from": datetime.date(2025, 2, 1), "rate": 1.0}, {"from": datetime.date(2025, 2, 15), "rate": 2.0}]
        assert _day_weighted_month_rate("2025-02", segments) == pytest.approx(1.5)

    @pytest.mark.parametrize(
        "segments",
        [
            [],
            [{"from": "2025-09-02", "rate": 1.0}],
            [{"from": "2025-09-01", "rate": 1.0}, {"from": "2025-10-01", "rate": 2.0}],
            [{"from": "2025-09-01", "rate": 1.0}, {"from": "2025-09-01", "rate": 2.0}],
            [
                {"from": "2025-09-01", "rate": 1.0},
                {"from": "2025-09-20", "rate": 2.0},
                {"from": "2025-09-10", "rate": 3.0},
            ],
        ],
    )
    def test_bad_segments_raise(self, segments):
        with pytest.raises(ValueError):
            _day_weighted_month_rate("2025-09", segments)

    def test_replaces_the_month_and_rounds_to_tariff_precision(self):
        out = self._out({"2025-08": 0.061784, "2025-09": 0.061784, "2025-10": 0.060016})
        c = self._correction("2025-09", 0.061784, [("2025-09-01", 0.061784), ("2025-09-15", 0.060016)])
        applied = apply_rate_corrections(out, [c])
        rates = out["add_to_drr"]["charges"]["transmission"]["monthly_rates"]
        assert rates == {"2025-08": 0.061784, "2025-09": 0.060841, "2025-10": 0.060016}
        assert applied == [{"charge": "transmission", "month": "2025-09", "arcadia_rate": 0.061784, "rate": 0.060841}]

    def test_stops_when_arcadia_no_longer_gives_the_rate_it_corrects(self):
        out = self._out({"2025-05": 0.061784})
        c = self._correction("2025-05", 0.056688, [("2025-05-01", 0.061784)])
        with pytest.raises(ValueError, match="Arcadia now gives"):
            apply_rate_corrections(out, [c])

    def test_month_outside_the_window_is_skipped(self):
        out = self._out({"2026-01": 0.064531})
        c = self._correction("2025-05", 0.056688, [("2025-05-01", 0.061784)])
        assert apply_rate_corrections(out, [c]) == []
        assert out["add_to_drr"]["charges"]["transmission"]["monthly_rates"] == {"2026-01": 0.064531}

    def test_unknown_charge_raises(self):
        out = self._out({"2025-05": 0.056688})
        c = {**self._correction("2025-05", 0.056688, [("2025-05-01", 0.061784)]), "charge": "nope"}
        with pytest.raises(ValueError, match="found in 0 sections"):
            apply_rate_corrections(out, [c])

    def test_one_period_of_a_charge_held_by_period(self):
        # PSEG Long Island January 2025: Arcadia gives the summer peak rate for the winter peak.
        out = self._out({})
        out["add_to_drr"]["charges"]["transmission"] = {
            "charge_unit": "$/kWh",
            "monthly_rates": {
                "summer_on_peak": {"2025-01": 0.241457, "2025-02": 0.234327},
                "winter_on_peak": {"2025-01": 0.241457, "2025-02": 0.25324},
            },
        }
        c = {**self._correction("2025-01", 0.241457, [("2025-01-01", 0.260945)]), "period": "winter_on_peak"}
        applied = apply_rate_corrections(out, [c])
        rates = out["add_to_drr"]["charges"]["transmission"]["monthly_rates"]
        assert rates["winter_on_peak"] == {"2025-01": 0.260945, "2025-02": 0.25324}
        assert rates["summer_on_peak"] == {"2025-01": 0.241457, "2025-02": 0.234327}
        assert applied == [
            {
                "charge": "transmission",
                "period": "winter_on_peak",
                "month": "2025-01",
                "arcadia_rate": 0.241457,
                "rate": 0.260945,
            }
        ]

    def test_period_the_charge_does_not_have_raises(self):
        out = self._out({"2025-01": 0.241457})
        c = {**self._correction("2025-01", 0.241457, [("2025-01-01", 0.260945)]), "period": "winter_on_peak"}
        with pytest.raises(ValueError, match="has no period 'winter_on_peak'"):
            apply_rate_corrections(out, [c])

    def test_charge_held_by_period_needs_the_period_named(self):
        out = self._out({})
        out["add_to_drr"]["charges"]["transmission"] = {
            "charge_unit": "$/kWh",
            "monthly_rates": {"winter_on_peak": {"2025-01": 0.241457}},
        }
        c = self._correction("2025-01", 0.241457, [("2025-01-01", 0.260945)])
        with pytest.raises(ValueError, match="names the period"):
            apply_rate_corrections(out, [c])

    def test_tiered_charge_raises(self):
        out = self._out({})
        out["add_to_drr"]["charges"]["transmission"] = {"charge_unit": "$/kWh", "tiers": []}
        c = self._correction("2025-05", 0.056688, [("2025-05-01", 0.061784)])
        with pytest.raises(ValueError, match="only flat charges"):
            apply_rate_corrections(out, [c])

    def test_load_requires_reason_and_sources(self, tmp_path):
        import yaml

        c = self._correction("2025-05", 0.056688, [("2025-05-01", 0.061784)])
        path = tmp_path / "pseg_rate_corrections.yaml"
        path.write_text(yaml.safe_dump({"utility": "pseg", "corrections": [c]}))
        assert load_rate_corrections(path, "pseg") == [c]
        with pytest.raises(ValueError, match="not 'coned'"):
            load_rate_corrections(path, "coned")
        path.write_text(yaml.safe_dump({"utility": "pseg", "corrections": [{**c, "sources": []}]}))
        with pytest.raises(ValueError, match="missing sources"):
            load_rate_corrections(path, "pseg")

    def test_pseg_file_is_complete(self):
        from pathlib import Path

        path = Path(__file__).resolve().parents[1] / (
            "rate_design/hp_rates/nj/config/rev_requirement/top-ups/rate_corrections/pseg_rate_corrections.yaml"
        )
        corrections = load_rate_corrections(path, "pseg")
        assert [(c["charge"], c["month"]) for c in corrections] == [
            ("transmission_rate_adjustment", "2025-05"),
            ("transmission_rate_adjustment", "2025-09"),
            ("transmission_rate_adjustment", "2026-07"),
        ]
        for c in corrections:
            for src in c["sources"]:
                assert src["short_url"] == f"https://pub.switch.box/{src['citekey']}"
                assert src["source_url"].startswith("https://nj.pseg.com/")

    def test_main_applies_corrections_after_tax_removal(self, tmp_path, monkeypatch):
        import json
        import sys

        import yaml

        from utils.data_prep.tariffs.electric import fetch_monthly_rates as fmr

        name = "Transmission Rate"
        path_charges = tmp_path / "charges.json"
        path_charges.write_text(
            json.dumps(
                {"1": {"decision": "add_to_drr", "master_charge": name, "rate_name": name, "charge_unit": "$/kWh"}}
            )
        )
        corrections = {
            "utility": "pseg",
            "corrections": [
                {**self._correction("2025-05", 0.056688, [("2025-05-01", 0.061784)]), "charge": "transmission_rate"}
            ],
        }
        path_corrections = tmp_path / "pseg_rate_corrections.yaml"
        path_corrections.write_text(yaml.safe_dump(corrections))
        path_out = tmp_path / "out.yaml"

        def fake_fetch(_base_url, _auth, _tariff_id, from_dt):
            with_tax = 0.060444 if from_dt < "2025-06" else 0.065877  # Arcadia: new rate from June
            rate = {
                "rateName": name,
                "chargeType": "CONSUMPTION_BASED",
                "variableRateKey": None,
                "season": None,
                "timeOfUse": None,
                "rateBands": [],
                "entries": [{"rateAmount": with_tax, "fromDateTime": "", "toDateTime": ""}],
            }
            return {1: rate}, set()

        monkeypatch.setenv("ARCADIA_APP_ID", "x")
        monkeypatch.setenv("ARCADIA_APP_KEY", "y")
        monkeypatch.setattr(fmr, "_fetch_tariff_rates", fake_fetch)
        monkeypatch.setattr(fmr.time, "sleep", lambda _s: None)
        argv = ["x", "--utility", "pseg", "--start", "2025-04", "--end", "2025-06"]
        argv += ["--path-charge-list", str(path_charges), "--output", str(path_out)]
        monkeypatch.setattr(sys, "argv", [*argv, "--path-rate-corrections", str(path_corrections)])
        fmr.main()
        out = yaml.safe_load(path_out.read_text())
        rates = out["add_to_drr"]["charges"]["transmission_rate"]["monthly_rates"]
        assert rates == {"2025-04": 0.056688, "2025-05": 0.061784, "2025-06": 0.061784}
        assert out["rate_corrections"] == [
            {"charge": "transmission_rate", "month": "2025-05", "arcadia_rate": 0.056688, "rate": 0.061784}
        ]
        assert list(out).index("rate_corrections") < list(out).index("add_to_drr")
