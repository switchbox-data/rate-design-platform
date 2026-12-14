"""Validate the EIA-861 yearly sales dataset used by data/eia/861/fetch_electric_utility_stat_parquets.py.

Confirms required columns and customer_class values exist so the script's
dynamic aggregation is safe, and that written partitions have the fixed output schema.
Uses the same parquet URL as the script (PUDL_YEARLY_SALES_URL in data/eia/constants.py).
"""

import datetime
import importlib.util
import subprocess
from io import StringIO
from pathlib import Path
from types import ModuleType

import polars as pl
import pyarrow.parquet as pq
import pytest

from data.eia.constants import PUDL_YEARLY_SALES_URL

CORE_EIA861_YEARLY_SALES_URL = PUDL_YEARLY_SALES_URL
FETCH_SCRIPT_PATH = Path(__file__).resolve().parent.parent / "data/eia/861/fetch_electric_utility_stat_parquets.py"


def _load_fetch_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("fetch_electric_utility_stat_parquets", FETCH_SCRIPT_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {FETCH_SCRIPT_PATH}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


REQUIRED_COLUMNS = frozenset(
    {
        "utility_id_eia",
        "state",
        "report_date",
        "entity_type",
        "utility_name_eia",
        "business_model",
        "customer_class",
        "sales_mwh",
        "sales_revenue",
        "customers",
    }
)

# Known customer classes in PUDL EIA-861 yearly sales (verified by inspection)
EXPECTED_CUSTOMER_CLASSES = frozenset(
    {
        "commercial",
        "industrial",
        "other",
        "residential",
        "transportation",
    }
)


@pytest.fixture(scope="module")
def eia861_yearly_sales_df() -> pl.DataFrame:
    """Load PUDL EIA-861 yearly sales once per test module to avoid repeated S3 downloads."""
    return pl.read_parquet(CORE_EIA861_YEARLY_SALES_URL)


def test_eia861_yearly_sales_has_required_columns(eia861_yearly_sales_df: pl.DataFrame):
    """Dataset must have all columns the utility stats script aggregates on."""
    missing = REQUIRED_COLUMNS - set(eia861_yearly_sales_df.columns)
    assert not missing, f"Missing columns: {missing}"


def test_eia861_yearly_sales_customer_class_values(
    eia861_yearly_sales_df: pl.DataFrame,
):
    """customer_class must match expected set so per-class columns are predictable.

    Uses exact set equality: fails if the dataset has extra classes (unaccounted for)
    or is missing any expected class.
    """
    classes = eia861_yearly_sales_df.select("customer_class").unique().to_series().cast(pl.Utf8).to_list()
    actual = frozenset(classes)
    assert actual == EXPECTED_CUSTOMER_CLASSES, (
        f"customer_class values changed: expected {EXPECTED_CUSTOMER_CLASSES}, got {actual}"
    )


def test_eia861_yearly_sales_has_investor_owned_data_for_sample_state(
    eia861_yearly_sales_df: pl.DataFrame,
):
    """At least one state (NY) has Investor Owned rows with all customer classes."""
    df = eia861_yearly_sales_df.filter(pl.col("state") == "NY").filter(pl.col("entity_type") == "Investor Owned")
    assert df.height > 0, "No NY Investor Owned rows in dataset"
    classes_in_data = df.select("customer_class").unique().to_series().cast(pl.Utf8).to_list()
    assert frozenset(classes_in_data) == EXPECTED_CUSTOMER_CLASSES, (
        f"NY IOU data missing some customer classes: got {set(classes_in_data)}"
    )


def test_utility_code_column_present_and_mapped():
    """Script output includes utility_code; known EIA IDs map to expected std_names."""
    from pathlib import Path

    project_root = Path(__file__).resolve().parent.parent
    result = subprocess.run(
        [
            "uv",
            "run",
            "python",
            "data/eia/861/fetch_electric_utility_stat_parquets.py",
            "NY",
        ],
        capture_output=True,
        text=True,
        cwd=project_root,
    )
    assert result.returncode == 0, f"Script failed: {result.stderr}"

    df = pl.read_csv(StringIO(result.stdout))
    assert "utility_code" in df.columns

    # Known EIA ID -> std_name mappings (IOU + State e.g. LIPA)
    expected = {
        4226: "coned",
        13573: "nimo",
        13511: "nyseg",
        16183: "rge",
        3249: "cenhud",
        14154: "or",
        11171: "psegli",  # Long Island Power Authority (State)
    }
    for eia_id, std_name in expected.items():
        row = df.filter(pl.col("utility_id_eia") == eia_id)
        assert not row.is_empty(), f"EIA ID {eia_id} not in output"
        assert row["utility_code"][0] == std_name, (
            f"EIA ID {eia_id}: expected utility_code {std_name}, got {row['utility_code'][0]}"
        )


def test_ny_csv_has_expected_schema_and_2024_data():
    """Single-state CSV for NY has expected columns and contains 2024 data for known utilities."""
    project_root = Path(__file__).resolve().parent.parent
    result = subprocess.run(
        [
            "uv",
            "run",
            "python",
            "data/eia/861/fetch_electric_utility_stat_parquets.py",
            "NY",
        ],
        capture_output=True,
        text=True,
        cwd=project_root,
    )
    assert result.returncode == 0, f"Script failed: {result.stderr}"
    df = pl.read_csv(StringIO(result.stdout))
    # Schema: year plus script output columns (no state in CSV)
    assert "year" in df.columns
    assert "utility_id_eia" in df.columns
    assert "utility_code" in df.columns
    assert "total_sales_mwh" in df.columns
    assert "total_sales_revenue" in df.columns
    # 2024 is present (dataset coverage through 2024)
    years = df["year"].unique().to_list()
    assert 2024 in years, f"Expected year 2024 in output, got {sorted(years)}"
    # Known NY utilities have 2024 rows with positive sales
    ny_2024 = df.filter(pl.col("year") == 2024)
    known_eia_ids = {4226, 13573, 13511, 16183, 3249, 14154, 11171}
    for eia_id in known_eia_ids:
        row = ny_2024.filter(pl.col("utility_id_eia") == eia_id)
        assert not row.is_empty(), f"EIA ID {eia_id} missing from NY 2024 output"
        assert row["total_sales_mwh"][0] > 0, f"EIA ID {eia_id} has non-positive total_sales_mwh for 2024"


def test_base_lazy_casts_inputs_to_float32(monkeypatch: pytest.MonkeyPatch):
    """Inputs are cast to Float32 before summing, so sums match the partitions already on S3."""
    mod = _load_fetch_module()
    pudl_like = pl.LazyFrame(
        {
            "report_date": [datetime.date(2025, 1, 1)],
            "sales_mwh": [1000.5],
            "sales_revenue": [250000.25],
            "customers": [1_220_644],
        }
    )
    monkeypatch.setattr(mod.pl, "scan_parquet", lambda *_args, **_kwargs: pudl_like)
    schema = mod._base_lazy().collect_schema()
    for column in ("sales_mwh", "sales_revenue", "customers"):
        assert schema[column] == pl.Float32


def test_written_partitions_match_output_schema(tmp_path: Path):
    """Partitions written from PUDL-typed input (Int64 counts, Float64 MWh/revenue) have OUTPUT_SCHEMA types."""
    mod = _load_fetch_module()
    rows = []
    for year in (2024, 2025):
        for c in mod.CUSTOMER_CLASSES_ORDERED:
            rows.append(
                {
                    "utility_id_eia": 1167,
                    "state": "MD",
                    "report_date": datetime.date(year, 1, 1),
                    "utility_name_eia": "Baltimore Gas & Electric Co",
                    "business_model": "retail",
                    "entity_type": "Investor Owned",
                    "customer_class": c,
                    "sales_mwh": 1000.5,
                    "sales_revenue": 250000.25,
                    "customers": 1_220_644,
                }
            )
    pudl_like = pl.DataFrame(
        rows,
        schema={
            "utility_id_eia": pl.Int64,
            "state": pl.String,
            "report_date": pl.Date,
            "utility_name_eia": pl.String,
            "business_model": pl.Categorical,
            "entity_type": pl.String,
            "customer_class": pl.Categorical,
            "sales_mwh": pl.Float64,
            "sales_revenue": pl.Float64,
            "customers": pl.Int64,
        },
    )
    lf = pudl_like.lazy().with_columns(pl.col("report_date").dt.year().alias("year"))
    result = mod._aggregated_lazy(lf, mod._utility_code_map_df()).collect()
    mod.write_partitions(result, tmp_path)

    for year in (2024, 2025):
        path = tmp_path / f"year={year}" / "state=MD" / "data.parquet"
        assert path.exists(), f"missing {path}"
        df = pl.read_parquet(path, hive_partitioning=False)
        expected = {k: v for k, v in mod.OUTPUT_SCHEMA.items() if k in df.columns}
        assert dict(df.schema) == expected
        assert set(mod.OUTPUT_SCHEMA) - set(df.columns) <= {"year", "state"}
        assert df["residential_customers"][0] == 1_220_644
    full = pl.read_parquet(tmp_path / "year=2025" / "state=MD" / "data.parquet")
    assert dict(full.schema) == dict(mod.OUTPUT_SCHEMA)
    # File-level schemas are identical across years.
    assert pq.read_schema(tmp_path / "year=2024/state=MD/data.parquet").equals(
        pq.read_schema(tmp_path / "year=2025/state=MD/data.parquet")
    )
