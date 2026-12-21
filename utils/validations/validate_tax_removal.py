"""Check every before-tax value that has a source figure: put the taxes back and compare.

For each state under rate_design/hp_rates/ this checks, from files in the repo
and with no network access:

- **Gas tariffs.** Each raw Rate Acuity report (``config/tariffs/gas/<key>.csv``)
  goes through the fetch's own tax removal; every before-tax value must give
  the fetched figure when the taxes are put back. Where a tax was taken out,
  the tariff JSON next to the report must also be exactly what the report
  gives, so the file CAIRO reads holds those before-tax values.
- **Tariff components.** A tariff built from a tariff book holds sums of rates.
  Each ``<tariff_key>_components.yaml`` in
  ``config/rev_requirement/top-ups/default_tariffs`` lists the rates behind
  every value of its tariff files; the rates must add up to the value the
  tariff file holds, and each one's before-tax amount must be its fetched
  amount with its revenue tax taken out. That ties a source value recorded for
  one rate to the tariff CAIRO reads.
- **Source values.** Each figure in ``config/taxes/source_values.yaml`` (read by
  hand from a filed document) must be what the platform's before-tax value
  gives when the taxes inside the figure are put back.

Exits with status 1 if any value does not match. The gas and monthly-rate
fetches run the same check on what they fetch, before writing anything. See
context/methods/data_prep/tariffs/with_tax_values.md.

Usage:
    uv run python utils/validations/validate_tax_removal.py            # every state
    uv run python utils/validations/validate_tax_removal.py --state md
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from datetime import date
from pathlib import Path

import polars as pl
import yaml

from utils import get_project_root
from utils.data_prep.tariffs.electric.tariff_components import COMPONENTS_SUFFIX, component_problems
from utils.data_prep.tariffs.gas.fetch_gas_tariffs_rateacuity import (
    build_tariff_item,
    load_config,
    load_fetch_configs,
    take_taxes_out,
)
from utils.validations.tax_removal import (
    SOURCE_VALUES_FILENAME,
    Removal,
    TaxRemovalError,
    failed,
    load_source_values,
    source_value_removals,
)

log = logging.getLogger(__name__)
_DATE_COLUMN = re.compile(r"^(\d{1,2})/\d{1,2}/(\d{4})$")


def state_config_dirs(path_hp_rates: Path, states: list[str] | None = None) -> dict[str, Path]:
    """Return ``{state: config directory}`` for the states asked for, or for every state that has one."""
    found = {p.parent.name: p for p in sorted(path_hp_rates.glob("*/config")) if p.is_dir()}
    if not states:
        return found
    missing = sorted({s.lower() for s in states} - set(found))
    if missing:
        raise SystemExit(f"No config directory for state(s) {missing} under {path_hp_rates}; found {sorted(found)}")
    return {s.lower(): found[s.lower()] for s in states}


def gas_removals(path_config_dir: Path) -> tuple[list[Removal], int, list[str]]:
    """Check a state's gas tariffs against their raw Rate Acuity reports.

    Reads each ``rateacuity_tariffs*.yaml`` in ``tariffs/gas`` and the raw CSV
    of each tariff it lists; a tariff with no CSV next to it is skipped.
    Returns every fetched value paired with its before-tax value, how many
    reports were read, and the tariffs with a tax taken out whose JSON is not
    what the report gives.

    The JSON is compared only where a tax was taken out. Other tariff JSONs
    can predate the current fetch (no description, older period layout), and
    with no tax in them there is no tax removal to check.
    """
    path_gas_dir = path_config_dir / "tariffs" / "gas"
    removals: list[Removal] = []
    reports = 0
    not_from_report: list[str] = []
    for path_yaml in sorted(path_gas_dir.glob("rateacuity_tariffs*.yaml")):
        _state, utilities_config = load_config(path_yaml)
        configs = load_fetch_configs(path_yaml, utilities_config)
        for utility_shortcode, tariff_map in utilities_config.items():
            for tariff_key, schedule_name in tariff_map.items():
                path_csv = path_gas_dir / f"{tariff_key}.csv"
                if not path_csv.is_file():
                    continue
                as_fetched = pl.read_csv(path_csv, infer_schema_length=None)
                before_tax, found, _tax_notes, _revenue_tax_notes = take_taxes_out(
                    as_fetched, tariff_key=tariff_key, utility_shortcode=utility_shortcode, configs=configs
                )
                removals.extend(found)
                reports += 1
                tax_taken_out = before_tax.height < as_fetched.height or any(r.taxes for r in found)
                path_json = path_gas_dir / f"{tariff_key}.json"
                if not tax_taken_out or not path_json.is_file():
                    continue
                committed = json.loads(path_json.read_text())
                first_month = next(m for m in map(_DATE_COLUMN.match, as_fetched.columns) if m)
                item = build_tariff_item(
                    as_fetched,
                    tariff_key=tariff_key,
                    utility_shortcode=utility_shortcode,
                    utility_name=committed["items"][0]["utility"],
                    schedule_name=schedule_name,
                    start_month=date(int(first_month.group(2)), int(first_month.group(1)), 1),
                    apply_percentages=False,
                    configs=configs,
                )
                if json.loads(json.dumps({"items": [item]})) != committed:
                    not_from_report.append(str(path_json.relative_to(path_config_dir)))
    return removals, reports, not_from_report


def tariff_component_checks(path_config_dir: Path) -> tuple[int, int, list[str]]:
    """Check a state's tariff-book tariffs against the rates recorded behind them.

    Reads each components file the tariff-book fetch wrote and the tariff
    files it names in ``tariffs/electric``. Returns how many tariff values
    were checked, in how many tariff files, and a line for each thing wrong.
    """
    path_components_dir = path_config_dir / "rev_requirement" / "top-ups" / "default_tariffs"
    path_tariffs_dir = path_config_dir / "tariffs" / "electric"
    checked = files = 0
    problems: list[str] = []
    for path_yaml in sorted(path_components_dir.glob(f"*{COMPONENTS_SUFFIX}")):
        recorded = yaml.safe_load(path_yaml.read_text()) or {}
        for filename, components in (recorded.get("tariffs") or {}).items():
            path_tariff = path_tariffs_dir / filename
            if not path_tariff.is_file():
                problems.append(f"{path_yaml.name}: no tariff file {filename} in {path_tariffs_dir.name}/")
                continue
            item = json.loads(path_tariff.read_text())["items"][0]
            n, found = component_problems(components, item, filename)
            checked += n
            files += 1
            problems.extend(found)
    return checked, files, problems


def validate_state(state: str, path_config_dir: Path) -> list[str]:
    """Check one state; print a line per kind of value and return a line for each thing that is wrong."""
    gas, reports, not_from_report = gas_removals(path_config_dir)
    taxed = sum(1 for r in gas if r.taxes)
    print(
        f"{state}: gas tariffs: {len(gas)} fetched value(s) in {reports} report(s), "
        f"{taxed} with a tax taken out, {len(failed(gas))} not rebuilt, "
        f"{len(not_from_report)} tariff file(s) not what the report gives"
    )
    tariff_values, tariff_files, component_lines = tariff_component_checks(path_config_dir)
    print(
        f"{state}: tariff components: {tariff_values} tariff value(s) in {tariff_files} tariff file(s) built from "
        f"a tariff book, {len(component_lines)} not the sum of the rates behind them"
    )
    values = load_source_values(path_config_dir / "taxes" / SOURCE_VALUES_FILENAME)
    sourced = source_value_removals(path_config_dir, values)
    taxed = sum(1 for r in sourced if r.taxes)
    print(
        f"{state}: source values: {len(sourced)} value(s) held for {len(values)} filed figure(s), "
        f"{taxed} with a tax inside the filed figure, {len(failed(sourced))} not rebuilt"
    )
    return (
        [r.describe() for r in failed(gas) + failed(sourced)]
        + [
            f"{state}/config/{name}: not what its raw report gives with the taxes taken out; fetch it again"
            for name in not_from_report
        ]
        + [f"{state}: {line}" for line in component_lines]
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--state",
        action="append",
        help="State to check (ct, md, nj, ny, ri). Repeat for several. Default: every state.",
    )
    parser.add_argument(
        "--path-hp-rates",
        type=Path,
        default=None,
        help="Directory holding one directory per state. Default: rate_design/hp_rates in this repo.",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.ERROR, format="%(levelname)s %(message)s")
    path_hp_rates = args.path_hp_rates or get_project_root() / "rate_design" / "hp_rates"
    bad: list[str] = []
    try:
        for state, path_config_dir in state_config_dirs(path_hp_rates, args.state).items():
            bad.extend(validate_state(state, path_config_dir))
    except TaxRemovalError as e:
        raise SystemExit(f"Tax removal check could not be made: {e}") from None
    if bad:
        print(f"\n{len(bad)} problem(s). A before-tax value must give its source figure when the taxes are put back:")
        for line in bad:
            print(f"  - {line}")
        sys.exit(1)
    print("Every before-tax value gives its source figure when the taxes are put back.")


if __name__ == "__main__":
    main()
