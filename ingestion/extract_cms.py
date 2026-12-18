import argparse
import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from cms_config import DATASETS


BASE_URL = "https://data.cms.gov/provider-data/api/1"
BATCH_SIZE = 1500

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"


def create_session():
    """
    Create an HTTP session with automatic retries.
    """

    retry_strategy = Retry(
        total=5,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )

    adapter = HTTPAdapter(max_retries=retry_strategy)

    session = requests.Session()
    session.mount("https://", adapter)

    return session


def extract_records(payload):
    """
    Extract records from the CMS API response.
    """

    if isinstance(payload, list):
        return payload

    if isinstance(payload, dict):

        if "results" in payload:
            return payload["results"]

        if "data" in payload:
            return payload["data"]

    raise ValueError(
        "CMS API response did not contain an expected results structure."
    )


def calculate_sha256(file_path):
    """
    Calculate a SHA-256 checksum for a file.
    """

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        while True:
            chunk = file.read(8192)

            if not chunk:
                break

            sha256.update(chunk)

    return sha256.hexdigest()


def ingest_dataset(dataset_key):
    """
    Download one CMS dataset and save it to the local RAW layer.
    """

    dataset = DATASETS[dataset_key]

    dataset_id = dataset["dataset_id"]
    description = dataset["description"]

    batch_id = str(uuid.uuid4())

    now = datetime.now(timezone.utc)

    ingested_at = now.isoformat()
    snapshot_date = now.date().isoformat()
    timestamp = now.strftime("%Y%m%dT%H%M%SZ")

    output_directory = (
        RAW_DATA_DIR
        / dataset_key
        / f"snapshot_date={snapshot_date}"
    )

    output_directory.mkdir(parents=True, exist_ok=True)

    output_file = (
        output_directory
        / f"{dataset_key}_{timestamp}.csv"
    )

    metadata_file = (
        output_directory
        / f"{dataset_key}_{timestamp}_metadata.json"
    )

    url = (
        f"{BASE_URL}/datastore/query/"
        f"{dataset_id}/0"
    )

    session = create_session()

    offset = 0
    total_rows = 0
    first_batch = True

    print()
    print("=" * 60)
    print(f"Dataset: {description}")
    print(f"Dataset ID: {dataset_id}")
    print(f"Batch ID: {batch_id}")
    print("=" * 60)

    while True:

        params = {
            "limit": BATCH_SIZE,
            "offset": offset,
        }

        print(f"Requesting records starting at offset {offset:,}...")

        response = session.get(
            url,
            params=params,
            timeout=60,
        )

        response.raise_for_status()

        payload = response.json()

        records = extract_records(payload)

        if not records:
            break

        df = pd.DataFrame(records)

        # Add ingestion metadata.
        # We are NOT changing CMS business data.
        df["source_file"] = output_file.name
        df["source_system"] = "CMS_PROVIDER_DATA_CATALOG"
        df["ingested_at"] = ingested_at
        df["batch_id"] = batch_id
        df["snapshot_date"] = snapshot_date

        df.to_csv(
            output_file,
            mode="w" if first_batch else "a",
            header=first_batch,
            index=False,
        )

        first_batch = False

        rows_received = len(df)
        total_rows += rows_received

        print(
            f"Downloaded {rows_received:,} rows "
            f"({total_rows:,} total)"
        )

        if rows_received < BATCH_SIZE:
            break

        offset += BATCH_SIZE

    if total_rows == 0:
        raise RuntimeError(
            f"No records were downloaded for {dataset_key}."
        )

    checksum = calculate_sha256(output_file)

    metadata = {
        "dataset_key": dataset_key,
        "dataset_name": description,
        "dataset_id": dataset_id,
        "source_system": "CMS_PROVIDER_DATA_CATALOG",
        "source_url": url,
        "source_file": output_file.name,
        "ingested_at": ingested_at,
        "batch_id": batch_id,
        "snapshot_date": snapshot_date,
        "row_count": total_rows,
        "sha256": checksum,
    }

    with open(metadata_file, "w", encoding="utf-8") as file:
        json.dump(metadata, file, indent=4)

    print()
    print(f"SUCCESS: {description}")
    print(f"Rows downloaded: {total_rows:,}")
    print(f"CSV: {output_file}")
    print(f"Metadata: {metadata_file}")
    print()


def main():

    parser = argparse.ArgumentParser(
        description="Extract hospital data from the CMS Provider Data Catalog."
    )

    parser.add_argument(
        "--dataset",
        choices=list(DATASETS.keys()),
        help="Name of one CMS dataset to ingest.",
    )

    parser.add_argument(
        "--all",
        action="store_true",
        help="Ingest every configured CMS dataset.",
    )

    args = parser.parse_args()

    if args.all:

        for dataset_key in DATASETS:
            ingest_dataset(dataset_key)

    elif args.dataset:

        ingest_dataset(args.dataset)

    else:

        parser.print_help()


if __name__ == "__main__":
    main()