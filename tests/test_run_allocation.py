"""Tests for the allocation runner: config, dispatch, checks, and writing."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
import yaml

from utils.data_prep.marginal_costs.inputs.context import Resolved
from utils.data_prep.marginal_costs.mc_manifest import UnpublishedCodeError
from utils.data_prep.marginal_costs.run_allocation import (
    METHODS,
    manifest_params,
    run,
    select_block,
    substitute,
    utilities_for,
)
from utils.data_prep.marginal_costs.supply_utils import build_cairo_8760_timestamps


def _clock(year: int, load: float = 10.0) -> pl.DataFrame:
    return build_cairo_8760_timestamps(year).with_columns(
        pl.col("timestamp").cast(pl.Datetime("us")),
        (pl.int_range(0, 8760).cast(pl.Float64) + load).alias("load_mw"),
    )


def _write_hive(base: Path, utility: str, year: int, load: float = 10.0) -> None:
    partition = base / f"utility={utility}" / f"year={year}"
    partition.mkdir(parents=True)
    _clock(year, load).write_parquet(partition / "data.parquet")


def _write_config(path: Path, document: dict) -> Path:
    path.write_text(yaml.safe_dump(document))
    return path


def _dist_pop(load_base: Path) -> dict:
    return {
        "dist_and_sub_tx": {
            "method": "top_n_load_share",
            "manifest_method": "pop",
            "output_column": "mc_total_per_kwh",
            "output_base": "s3://bucket/dist_and_sub_tx/",
            "utilities": ["acme"],
            "inputs": {
                "n_hours": 10,
                "annual_cost_kw_year": 100.0,
                "load": {"from": "hive_load", "path": str(load_base), "load_year": "{load_year}"},
            },
        }
    }


def test_substitute_turns_a_whole_string_integer_into_an_int() -> None:
    rendered = substitute(
        {"year": "{year}", "name": "ct_{year}", "nested": ["{utility}"]},
        {"utility": "acme", "year": 2025, "load_year": 2024},
    )
    assert rendered == {"year": 2025, "name": "ct_2025", "nested": ["acme"]}
    with pytest.raises(KeyError, match="season"):
        substitute("{season}", {"year": 2025})


def test_md_dist_allocation_reads_maryland_only_loads() -> None:
    """MD distribution reads utilities_by_jurisdiction/ (pepco = PEPCO load area − 1.06 × Pepco DC).

    Bulk transmission keeps the full PEP zone under utilities/.
    """
    path = Path(__file__).resolve().parents[1] / "rate_design/hp_rates/md/config/marginal_costs/allocation.yaml"
    document = yaml.safe_load(path.read_text())
    placeholders = {"utility": "pepco", "year": 2025, "load_year": 2025}

    dist = substitute(select_block(document, "dist_and_sub_tx", None, "pepco"), placeholders)
    assert set(dist["utilities"]) == {"bge", "pepco"}
    assert dist["inputs"]["load"] == {
        "from": "hive_load",
        "path": "s3://data.sb/pjm/hourly_demand/utilities_by_jurisdiction/",
        "load_source": "pjm_md_jurisdiction",
        "load_year": 2025,
    }

    bulk = substitute(select_block(document, "bulk_tx", None, "pepco"), placeholders)
    assert bulk["inputs"]["load"]["path"] == "s3://data.sb/pjm/hourly_demand/utilities/"

    v2 = substitute(select_block(document, "dist_and_sub_tx", "top100_2025", "pepco"), placeholders)
    assert set(v2["utilities"]) == {"bge", "pepco"}
    assert v2["output_tz"] == "standard"
    assert v2["output_base"] == "s3://data.sb/switchbox/marginal_costs_v2/md/dist_and_sub_tx/"
    assert v2["output_column"] == "mc_total_per_kwh"
    assert v2["inputs"]["load"] == {
        "from": "pjm_hive_load",
        "path": "s3://data.sb/pjm/hourly_demand/utilities_by_jurisdiction/",
        "load_source": "pjm_md_jurisdiction",
        "history_years": [2025],
    }


def test_select_block_variant_utility_and_unknowns() -> None:
    document = {
        "bulk_tx": {
            "method": "top_n_exceedance",
            "output_column": "bulk_tx_cost_enduse",
            "output_base": "s3://bucket/bulk_tx/",
            "utilities": ["ri"],
            "inputs": {},
            "alternatives": {
                "month_hour": {
                    "method": "month_hour",
                    "utilities": ["ct_eversource"],
                    "inputs": {"include_holidays": True},
                }
            },
        }
    }

    default = select_block(document, "bulk_tx", "top_n_exceedance", "ri")
    assert default["method"] == "top_n_exceedance"

    alternative = select_block(document, "bulk_tx", "month_hour", "ct_eversource")
    assert alternative["output_column"] == "bulk_tx_cost_enduse"
    assert alternative["output_base"] == "s3://bucket/bulk_tx/"
    assert alternative["utilities"] == ["ct_eversource"]

    with pytest.raises(ValueError, match="not in"):
        select_block(document, "bulk_tx", None, "missing")
    with pytest.raises(ValueError, match="Unknown variant"):
        select_block(document, "bulk_tx", "pop_kde", None)
    with pytest.raises(ValueError, match="no 'supply'"):
        select_block(document, "supply", None, None)


def test_top_n_load_share_runs_end_to_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _write_hive(tmp_path / "loads", "acme", 2025)
    config = _write_config(tmp_path / "allocation.yaml", _dist_pop(tmp_path / "loads"))

    result = run(
        config,
        "dist_and_sub_tx",
        "acme",
        2025,
        storage_options={},
        path_local_base=str(tmp_path / "out"),
    )

    assert result.height == 8760
    assert result.columns == ["timestamp", "mc_total_per_kwh"]
    assert float(result["mc_total_per_kwh"].sum()) == pytest.approx(100.0)
    written = pl.read_parquet(tmp_path / "out" / "utility=acme" / "year=2025" / "data.parquet")
    assert written.columns == ["timestamp", "utility", "year", "mc_total_per_kwh"]
    assert "pop_loads_utility_10h_load2025_2025usd" in capsys.readouterr().out


def test_each_method_recovers_its_annual_cost(tmp_path: Path) -> None:
    loads = tmp_path / "loads"
    _write_hive(loads, "acme", 2025)
    tables = tmp_path / "tables"
    tables.mkdir()
    rows = [{"month": month, "hour": hour, "mc_total_per_kwh": 1.0} for month in range(1, 13) for hour in range(24)]
    for name in ("weekday_secondary.parquet", "weekend_secondary.parquet"):
        pl.DataFrame(rows).write_parquet(tables / name)

    cases = [
        (
            "bulk_tx",
            {
                "method": "top_n_exceedance",
                "manifest_method": "isone_aesc_ptf",
                "output_column": "bulk_tx_cost_enduse",
                "output_base": "s3://bucket/bulk_tx/",
                "utilities": ["acme"],
                "inputs": {
                    "n_hours": 5,
                    "annual_cost_kw_year": 69.0,
                    "load": {"from": "hive_load", "path": str(loads), "load_year": "{load_year}"},
                },
            },
            "bulk_tx_cost_enduse",
            69.0,
        ),
        (
            "bulk_tx",
            {
                "method": "pop_kde",
                "manifest_method": "isone_aesc_ptf_pop_kde",
                "output_column": "bulk_tx_cost_enduse",
                "output_base": "s3://bucket/bulk_tx/",
                "utilities": ["acme"],
                "inputs": {
                    "year": "{year}",
                    "calendar_year": "{year}",
                    "annual_cost_kw_year": 69.0,
                    "load": {"from": "hive_load", "path": str(loads), "load_year": "{load_year}"},
                },
            },
            "bulk_tx_cost_enduse",
            69.0,
        ),
        (
            "dist_and_sub_tx",
            {
                "method": "month_hour",
                "manifest_method": "month_hour",
                "output_column": "mc_total_per_kwh",
                "output_base": "s3://bucket/dist_and_sub_tx/",
                "utilities": ["acme"],
                "inputs": {
                    "year": "{year}",
                    "calendar_year": "{year}",
                    "include_holidays": False,
                    "table_kind": "rates",
                    "annual_cost_kw_year": 40.0,
                    "weekday": {"from": "parquet", "path": str(tables / "weekday_secondary.parquet")},
                    "weekend": {"from": "parquet", "path": str(tables / "weekend_secondary.parquet")},
                },
            },
            "mc_total_per_kwh",
            40.0,
        ),
    ]
    for component, block, column, expected in cases:
        config = _write_config(tmp_path / f"{block['method']}.yaml", {component: block})
        result = run(config, component, "acme", 2025, storage_options={})
        assert result.columns == ["timestamp", column]
        assert float(result[column].sum()) == pytest.approx(expected)


def test_combine_sum_adds_component_costs(tmp_path: Path) -> None:
    year = 2025
    zone_base = tmp_path / "zones"
    partition = zone_base / "zone=LONGIL" / f"year={year}"
    partition.mkdir(parents=True)
    _clock(year).write_parquet(partition / "data.parquet")
    groups = tmp_path / "groups.csv"
    groups.write_text(
        "nested_localities_str,constraint_group,v_constraint_group_kw_yr,"
        "tightest_nested_locality,paying_localities\n"
        "LI,a,40,LI,LI\n"
    )
    mapping = tmp_path / "mapping.csv"
    mapping.write_text(
        "utility,load_zone_letter,lbmp_zone_name,icap_locality,gen_capacity_zone,capacity_weight\n"
        "toy,K,LONGIL,LI,LI,1\n"
    )
    config = _write_config(
        tmp_path / "allocation.yaml",
        {
            "bulk_tx": {
                "method": "seasonal_scr_exceedance",
                "manifest_method": "nyiso_scr",
                "combine": "sum",
                "output_column": "bulk_tx_cost_enduse",
                "output_base": "s3://bucket/bulk_tx/",
                "utilities": ["toy"],
                "inputs": {
                    "n_hours_per_season": 4,
                    "winter_months": [1, 2, 3, 10, 11, 12],
                    "components": {
                        "from": "nyiso_scr_components",
                        "constraint_groups": str(groups),
                        "zone_mapping": str(mapping),
                        "zone_loads": str(zone_base),
                        "load_year": "{load_year}",
                    },
                },
            }
        },
    )

    result = run(config, "bulk_tx", "toy", year, storage_options={})

    assert float(result["bulk_tx_cost_enduse"].sum()) == pytest.approx(40.0)


def test_unknown_method_and_annual_sum_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_hive(tmp_path / "loads", "acme", 2025)
    config = _write_config(tmp_path / "allocation.yaml", _dist_pop(tmp_path / "loads"))
    document = yaml.safe_load(config.read_text())
    document["dist_and_sub_tx"]["method"] = "not_a_method"
    config.write_text(yaml.safe_dump(document))
    with pytest.raises(ValueError, match="Unknown method"):
        run(config, "dist_and_sub_tx", "acme", 2025, storage_options={})

    config.write_text(yaml.safe_dump(_dist_pop(tmp_path / "loads")))

    def zeros(load: pl.DataFrame, annual_cost_kw_year: float, n_hours: int, *, output_column: str) -> pl.DataFrame:
        del annual_cost_kw_year, n_hours
        return load.select("timestamp", pl.lit(0.0).alias(output_column))

    monkeypatch.setitem(METHODS, "top_n_load_share", zeros)
    with pytest.raises(ValueError, match="Annual sum"):
        run(config, "dist_and_sub_tx", "acme", 2025, storage_options={})


def test_load_year_changes_the_output_base(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _write_hive(tmp_path / "loads", "acme", 2018)
    config = _write_config(tmp_path / "allocation.yaml", _dist_pop(tmp_path / "loads"))

    run(config, "dist_and_sub_tx", "acme", 2025, load_year=2018, storage_options={})

    assert "dist_and_sub_tx_load2018" in capsys.readouterr().out


def test_list_utilities_follows_the_variant(tmp_path: Path) -> None:
    config = _write_config(
        tmp_path / "allocation.yaml",
        {
            "dist_and_sub_tx": {
                "method": "top_n_load_share",
                "utilities": ["one", "two"],
                "alternatives": {"month_hour": {"method": "month_hour", "utilities": ["only"]}},
            }
        },
    )
    assert utilities_for(config, "dist_and_sub_tx") == ["one", "two"]
    assert utilities_for(config, "dist_and_sub_tx", "month_hour") == ["only"]


def test_upload_refuses_unpublished_code(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_hive(tmp_path / "loads", "acme", 2025)
    config = _write_config(tmp_path / "allocation.yaml", _dist_pop(tmp_path / "loads"))

    def refuse() -> None:
        raise UnpublishedCodeError("not published")

    def unused(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("inputs should not be resolved")

    monkeypatch.setattr(
        "utils.data_prep.marginal_costs.run_allocation.require_published_code",
        refuse,
    )
    monkeypatch.setattr("utils.data_prep.marginal_costs.run_allocation.resolve_input", unused)

    with pytest.raises(UnpublishedCodeError):
        run(config, "dist_and_sub_tx", "acme", 2025, upload=True, storage_options={})


def _write_pjm_aware(base: Path, utility: str, year: int) -> None:
    ts = pl.datetime_range(
        pl.datetime(year, 1, 1, time_zone="America/New_York"),
        pl.datetime(year, 12, 31, 23, time_zone="America/New_York"),
        "1h",
        eager=True,
    )
    partition = base / f"utility={utility}" / f"year={year}"
    partition.mkdir(parents=True)
    frame = pl.DataFrame({"timestamp": ts}).with_columns(
        (pl.int_range(0, len(ts)) % 997).cast(pl.Float64).alias("load_mw")
    )
    frame.write_parquet(partition / "data.parquet")


def _bulk_top_n_pop(load_base: Path, output_base: str, *, output_tz: str | None = "standard") -> dict:
    block: dict = {
        "method": "top_n_pop",
        "manifest_method": "pjm_nits_top_n_pop",
        "output_column": "bulk_tx_cost_enduse",
        "output_base": output_base,
        "utilities": ["bge"],
        "inputs": {
            "n_hours": 150,
            "year": "{year}",
            "calendar_year": "{year}",
            "annual_cost_kw_year": {"from": "pjm_nits", "year": "{year}"},
            "load": {"from": "pjm_hive_load", "path": str(load_base), "history_years": [2023, 2024, 2025]},
        },
    }
    if output_tz is not None:
        block["output_tz"] = output_tz
    return {"state": "md", "bulk_tx": block}


def test_top_n_pop_variant_writes_zone_aware_v2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    for year in (2023, 2024, 2025):
        _write_pjm_aware(tmp_path / "loads", "bge", year)
    config = _write_config(
        tmp_path / "allocation.yaml",
        _bulk_top_n_pop(tmp_path / "loads", "s3://bucket/marginal_costs_v2/md/bulk_tx_top150_hist3yr/"),
    )
    out = tmp_path / "marginal_costs_v2" / "out"
    result = run(config, "bulk_tx", "bge", 2025, storage_options={}, path_local_base=str(out))

    assert result.schema["timestamp"] == pl.Datetime("us", "EST")
    written = pl.read_parquet(out / "utility=bge" / "year=2025" / "data.parquet")
    assert written.schema["timestamp"] == pl.Datetime("us", "EST")
    assert written["timestamp"].dt.year().unique().to_list() == [2025]
    assert written.height == 8760
    printed = capsys.readouterr().out
    assert "pjm_nits_top150_pop_hist2023to2025_nits2025" in printed


def test_pjm_nits_pop_kde_writes_zone_aware_v2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """NJ's bulk_tx block: PSEG NITS on a pop_kde fit to five PJM history years."""
    years = [2021, 2022, 2023, 2024, 2025]
    for year in years:
        _write_pjm_aware(tmp_path / "loads", "pseg", year)
    block = {
        "method": "pop_kde",
        "manifest_method": "pjm_nits_pop_kde",
        "output_column": "bulk_tx_cost_enduse",
        "output_base": "s3://bucket/marginal_costs_v2/nj/bulk_tx/",
        "output_tz": "standard",
        "utilities": ["pseg"],
        "inputs": {
            "year": "{year}",
            "calendar_year": "{year}",
            "annual_cost_kw_year": {"from": "pjm_nits", "year": "{year}"},
            "load": {"from": "pjm_hive_load", "path": str(tmp_path / "loads"), "history_years": years},
        },
    }
    config = _write_config(tmp_path / "allocation.yaml", {"state": "nj", "bulk_tx": block})
    out = tmp_path / "marginal_costs_v2" / "out"
    result = run(config, "bulk_tx", "pseg", 2025, storage_options={}, path_local_base=str(out))

    assert result.schema["timestamp"] == pl.Datetime("us", "EST")
    assert result.height == 8760
    assert result["bulk_tx_cost_enduse"].sum() == pytest.approx(176.71)
    printed = capsys.readouterr().out
    assert "NITS zone: PSEG" in printed
    assert "pjm_nits_pop_kde_hist2021to2025_cal2025_nits2025" in printed


def test_dist_pop_kde_writes_zone_aware_v2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """NJ's dist_and_sub_tx block: an MC-table value on a pop_kde fit to five PJM history years."""
    years = [2021, 2022, 2023, 2024, 2025]
    for year in years:
        _write_pjm_aware(tmp_path / "loads", "pseg", year)
    table = tmp_path / "nj_marginal_costs_2025.csv"
    table.write_text("utility,sub_tx_and_dist_mc_kw_yr\npseg,68.98\n")
    block = {
        "method": "pop_kde",
        "manifest_method": "pop_kde",
        "output_column": "mc_total_per_kwh",
        "output_base": "s3://bucket/marginal_costs_v2/nj/dist_and_sub_tx/",
        "output_tz": "standard",
        "utilities": ["pseg"],
        "inputs": {
            "year": "{year}",
            "calendar_year": "{year}",
            "annual_cost_kw_year": {"from": "mc_table", "path": str(table), "column": "sub_tx_and_dist_mc_kw_yr"},
            "load": {"from": "pjm_hive_load", "path": str(tmp_path / "loads"), "history_years": years},
        },
    }
    config = _write_config(tmp_path / "allocation.yaml", {"state": "nj", "dist_and_sub_tx": block})
    out = tmp_path / "marginal_costs_v2" / "out"
    result = run(config, "dist_and_sub_tx", "pseg", 2025, storage_options={}, path_local_base=str(out))

    assert result.schema["timestamp"] == pl.Datetime("us", "EST")
    assert result.height == 8760
    assert result["mc_total_per_kwh"].sum() == pytest.approx(68.98)
    printed = capsys.readouterr().out
    assert "pop_kde_pjm_utility_hist2021to2025_cal2025_2025usd" in printed


def test_v2_output_base_requires_output_tz(tmp_path: Path) -> None:
    config = _write_config(
        tmp_path / "allocation.yaml",
        _bulk_top_n_pop(tmp_path / "loads", "s3://bucket/marginal_costs_v2/md/x/", output_tz=None),
    )
    with pytest.raises(ValueError, match="must be zone-aware"):
        run(config, "bulk_tx", "bge", 2025, storage_options={})


def test_output_tz_rejects_unknown_value_and_missing_state(tmp_path: Path) -> None:
    document = _bulk_top_n_pop(tmp_path / "loads", "s3://bucket/marginal_costs_v2/md/x/", output_tz="utc")
    with pytest.raises(ValueError, match="output_tz must be one of"):
        run(_write_config(tmp_path / "a.yaml", document), "bulk_tx", "bge", 2025, storage_options={})
    document = _bulk_top_n_pop(tmp_path / "loads", "s3://bucket/marginal_costs_v2/md/x/")
    del document["state"]
    with pytest.raises(ValueError, match="needs the state"):
        run(_write_config(tmp_path / "b.yaml", document), "bulk_tx", "bge", 2025, storage_options={})


def test_naive_frame_is_never_written_under_v2(tmp_path: Path) -> None:
    from utils.data_prep.marginal_costs.run_allocation import _assert_zone_aware_if_v2

    naive = _clock(2025).select("timestamp")
    with pytest.raises(ValueError, match="Refusing to write naive"):
        _assert_zone_aware_if_v2(naive, "s3://data.sb/switchbox/marginal_costs_v2/md/x/data.parquet")
    _assert_zone_aware_if_v2(naive, "s3://data.sb/switchbox/marginal_costs/md/x/data.parquet")


def test_pop_params_record_load_tz_only_when_set() -> None:
    """Distribution ``pop`` params gain ``load_tz`` only when the load was ranked on standard time."""
    annual = Resolved(
        28.6065,
        [],
        {"as_filed": 26.0, "dollar_year": 2022, "target_dollar_year": 2025, "cpi_factor": 1.1, "allocated": 28.6065},
    )
    resolved = {"annual_cost_kw_year": annual, "n_hours": Resolved(100, [], {})}
    prevailing = {"load_year": 2025, "load_source": "pjm_md_jurisdiction"}
    canonical = manifest_params(
        "dist_and_sub_tx", "pop", {**resolved, "load": Resolved(None, [], prevailing)}, 2025, 2025
    )
    assert "load_tz" not in canonical
    assert canonical["load_source"] == "pjm_md_jurisdiction"
    standard = manifest_params(
        "dist_and_sub_tx",
        "pop",
        {**resolved, "load": Resolved(None, [], {**prevailing, "history_years": [2025], "load_tz": "EST"})},
        2025,
        2025,
    )
    assert standard == {**canonical, "load_tz": "EST"}


def test_pjm_nits_pcaf_params_record_load_tz_only_when_set() -> None:
    """Standard-time ranking records its zone; the prevailing-clock canonical params are unchanged."""
    annual = Resolved(58.104, [], {"nits_dollar_year": 2025})
    n_hours = Resolved(150, [], {})
    canonical = manifest_params(
        "bulk_tx",
        "pjm_nits_pcaf",
        {"annual_cost_kw_year": annual, "n_hours": n_hours, "load": Resolved(None, [], {"load_year": 2025})},
        2025,
        2025,
    )
    assert canonical == {"k_peak_hours": 150, "load_year": 2025, "nits_dollar_year": 2025}
    standard = manifest_params(
        "bulk_tx",
        "pjm_nits_pcaf",
        {
            "annual_cost_kw_year": annual,
            "n_hours": n_hours,
            "load": Resolved(None, [], {"load_year": 2025, "history_years": [2025], "load_tz": "EST"}),
        },
        2025,
        2025,
    )
    assert standard == {**canonical, "load_tz": "EST"}
