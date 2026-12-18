"""Variant pipelines (pipeline_{utility}_report.yaml) stay separate from the default ones."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from rate_design.hp_rates.pipeline_config import (
    HP_RATES_DIR,
    PipelineConfig,
    _resolve_rr_yaml,
    _resolve_tariff_paths,
    generated_scenarios_path,
    load_pipeline_config,
)
from utils.post.pipeline_runs import pipeline_yaml_path

PIPELINE_YAMLS = sorted(HP_RATES_DIR.glob("*/config/scenarios/pipeline_*.yaml"))


def test_generated_scenarios_names_are_unchanged_for_default_pipelines() -> None:
    for state, utility in (("md", "bge"), ("ri", "rie"), ("ct", "ct_eversource")):
        path = pipeline_yaml_path(state, utility)
        generated = generated_scenarios_path(load_pipeline_config(path), path)
        assert generated == path.parent / f"scenarios_{utility}.yaml"


def test_every_pipeline_generates_its_own_scenarios_file() -> None:
    generated = [generated_scenarios_path(load_pipeline_config(p), p) for p in PIPELINE_YAMLS]
    assert len(set(generated)) == len(PIPELINE_YAMLS)


def test_pipeline_yaml_path_variant() -> None:
    assert pipeline_yaml_path("md", "bge").name == "pipeline_bge.yaml"
    assert pipeline_yaml_path("md", "bge", "").name == "pipeline_bge.yaml"
    assert pipeline_yaml_path("md", "bge", "report").name == "pipeline_bge_report.yaml"
    with pytest.raises(FileNotFoundError, match="pipeline_rie_report"):
        pipeline_yaml_path("ri", "rie", "report")


def _written_files(config: PipelineConfig) -> set[str]:
    """Tariff JSONs, tariff maps and derived RR YAMLs a pipeline reads or writes by name."""
    files: set[str] = set()
    for scenario in config.scenarios.values():
        for stage in ("precalc", "calibrated"):
            for variant in ("delivery", "supply"):
                tariffs, tariff_map, _ = _resolve_tariff_paths(config, scenario, stage, variant)
                files.update(tariffs.values())
                files.add(tariff_map)
            rr = _resolve_rr_yaml(config, scenario, stage)
            if scenario.subclass_config is not None:
                files.add(rr)
    return files


def test_bge_report_and_default_pipelines_share_no_generated_files() -> None:
    default = load_pipeline_config(pipeline_yaml_path("md", "bge"))
    report = load_pipeline_config(pipeline_yaml_path("md", "bge", "report"))
    assert not _written_files(default) & _written_files(report)


@pytest.mark.skipif(shutil.which("just") is None, reason="just is not installed")
@pytest.mark.parametrize(
    ("env", "recipe", "expected"),
    [
        ({}, "run-pipeline b", "md/config/scenarios/pipeline_bge.yaml"),
        ({}, "build-master-bills-prefect b", "--utilities bge --pipeline-variant  "),
        (
            {"PIPELINE_VARIANT": "report", "UTILITY": "pepco"},
            "run-pipeline b",
            "md/config/scenarios/pipeline_pepco_report.yaml",
        ),
        (
            {"PIPELINE_VARIANT": "report"},
            "build-master-bat-prefect b",
            "--utilities bge --pipeline-variant report",
        ),
    ],
)
@pytest.mark.parametrize("cwd", [HP_RATES_DIR, HP_RATES_DIR / "md"])
def test_just_dispatch_passes_overrides(
    tmp_path: Path, cwd: Path, env: dict[str, str], recipe: str, expected: str
) -> None:
    # A stub `uv` prints the command each recipe would run.
    stub = tmp_path / "uv"
    stub.write_text('#!/bin/sh\necho "$@"\n')
    stub.chmod(0o755)
    clean = {k: v for k, v in os.environ.items() if k not in ("UTILITY", "UTILITIES", "PIPELINE_VARIANT", "STATE")}
    result = subprocess.run(
        ["just", "s", "md", *recipe.split()],
        cwd=cwd,
        env={**clean, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}", **env},
        capture_output=True,
        text=True,
        check=True,
    )
    assert expected in result.stdout


def _run_md_recipe(tmp_path: Path, cwd: Path, env: dict[str, str], recipe: str) -> str:
    """Run `just s md <recipe>` with a stub `uv` that prints each command instead of running it."""
    stub = tmp_path / "uv"
    stub.write_text('#!/bin/sh\necho "$@"\n')
    stub.chmod(0o755)
    clean = {k: v for k, v in os.environ.items() if k not in ("UTILITY", "UTILITIES", "PIPELINE_VARIANT", "STATE")}
    result = subprocess.run(
        ["just", "s", "md", *recipe.split()],
        cwd=cwd,
        env={**clean, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}", **env},
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


@pytest.mark.skipif(shutil.which("just") is None, reason="just is not installed")
def test_md_report_recipe_runs_both_report_pipelines_at_report_participation(tmp_path: Path) -> None:
    out = _run_md_recipe(tmp_path, HP_RATES_DIR, {}, "run-report-with-lmi b")
    assert "md/config/scenarios/pipeline_bge_report.yaml" in out
    assert "md/config/scenarios/pipeline_pepco_report.yaml" in out
    assert "--utilities bge,pepco --pipeline-variant report" in out
    assert "--lmi-participation-rates 1.0 0.28" in out


@pytest.mark.skipif(shutil.which("just") is None, reason="just is not installed")
def test_md_testimony_recipe_keeps_default_pipeline_and_participation(tmp_path: Path) -> None:
    # A UTILITIES or PIPELINE_VARIANT left in the shell must not leak into the testimony flow.
    out = _run_md_recipe(
        tmp_path, HP_RATES_DIR, {"UTILITIES": "bge,pepco", "PIPELINE_VARIANT": "report"}, "run-with-lmi b"
    )
    assert "md/config/scenarios/pipeline_bge.yaml" in out
    assert "--utilities bge --pipeline-variant  " in out
    assert "--lmi-participation-rates 1.0 0.48" in out
    assert "_report" not in out
