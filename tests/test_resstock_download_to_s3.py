"""Data check against live S3: every metadata building has an hourly load file, and vice versa.

Also runnable as a script (``just -f data/resstock/Justfile test-download <STATE>``).
"""

import argparse
import io

import polars as pl
import pytest
from cloudpathlib import S3Path


@pytest.mark.aws
@pytest.mark.parametrize(
    "data_path,release,state,upgrade_id",
    [
        ("s3://data.sb/nrel/resstock/", "res_2024_amy2018_2", "NY", "00"),
        ("s3://data.sb/nrel/resstock/", "res_2024_amy2018_2", "RI", "00"),
    ],
)
def test_resstock_download_to_s3(data_path: str, release: str, state: str, upgrade_id: str):
    """Each upgrade's metadata bldg_ids match its load_curve_hourly files exactly."""
    release_dir = S3Path(data_path) / release
    if not release_dir.exists():
        raise FileNotFoundError(f"Release directory {release_dir} does not exist")

    for upgrade in upgrade_id.split(" "):
        metadata_path = release_dir / "metadata" / f"state={state}" / f"upgrade={upgrade}" / "metadata.parquet"
        if not metadata_path.exists():
            raise FileNotFoundError(f"Metadata file {metadata_path} does not exist")
        # Read via S3Path (boto3) so Polars doesn't need S3 credentials/region
        metadata_ids = set(pl.read_parquet(io.BytesIO(metadata_path.read_bytes()), columns=["bldg_id"])["bldg_id"])

        load_curve_hourly_dir = release_dir / "load_curve_hourly" / f"state={state}" / f"upgrade={upgrade}"
        if not load_curve_hourly_dir.exists():
            raise FileNotFoundError(f"Load curve hourly directory {load_curve_hourly_dir} does not exist")
        file_ids = {int(p.name.split("-")[0]) for p in load_curve_hourly_dir.glob("*.parquet")}

        no_file = sorted(metadata_ids - file_ids)
        no_metadata = sorted(file_ids - metadata_ids)
        assert not no_file and not no_metadata, (
            f"{release} {state} upgrade={upgrade}: {len(no_file)} metadata bldg_ids without an hourly file "
            f"{no_file[:10]}; {len(no_metadata)} hourly files without metadata {no_metadata[:10]}"
        )
        print(f"{release} {state} upgrade={upgrade}: {len(metadata_ids)} buildings, metadata and hourly files match")


def main():
    parser = argparse.ArgumentParser(description="Verify resstock data download.")
    parser.add_argument("--data_path", required=True, help="Base path for resstock data")
    parser.add_argument(
        "--release",
        required=True,
        help="Resstock release name (e.g. res_2024_amy2018_2)",
    )
    parser.add_argument("--state", required=True, help="State code (e.g. RI)")
    parser.add_argument("--upgrade_id", required=True, help="Space-separated upgrade ids (e.g. '00 02')")
    args = parser.parse_args()
    test_resstock_download_to_s3(
        data_path=args.data_path,
        release=args.release,
        state=args.state,
        upgrade_id=args.upgrade_id,
    )


if __name__ == "__main__":
    main()
