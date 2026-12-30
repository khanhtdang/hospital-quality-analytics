##### IMPORTS AND CONFIGURATION

import argparse
import csv
import hashlib
import json
import tempfile
from pathlib import Path
from uuid import UUID

from cms_config import DATASETS
from snowflake_connection import get_connection


PROJECT_ROOT = Path(__file__).resolve().parents[1]

RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"

RAW_SCHEMA = "HEALTHCARE_ANALYTICS.RAW"

STAGE_NAME = f"{RAW_SCHEMA}.CMS_RAW_STAGE"


TABLE_MAPPING = {
    "hospital_general": "HOSPITAL_GENERAL",
    "hcahps": "HCAHPS",
    "readmissions": "READMISSIONS",
    "infections": "INFECTIONS",
    "complications": "COMPLICATIONS"
}

#################################################################################################

##### FIND THE METADATA MANIFESTS

def find_manifests(dataset_key):
    """
    Find all extraction metadata files for a dataset.
    """

    dataset_directory = RAW_DATA_DIR / dataset_key

    manifests = sorted(
        dataset_directory.rglob("*_metadata.json")
    )

    if not manifests:
        raise FileNotFoundError(
            f"No metadata files found for {dataset_key}"
        )

    return manifests

#################################################################################################

##### VALIDATE EXTRACTED DATA

def validate_manifest(manifest_path):
    """
    Validate the extracted CSV against its metadata.
    """

    metadata = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    csv_name = manifest_path.name.replace(
        "_metadata.json",
        ".csv"
    )

    csv_path = manifest_path.parent / csv_name

    if not csv_path.exists():
        raise FileNotFoundError(csv_path)

    actual_hash = hashlib.sha256(
        csv_path.read_bytes()
    ).hexdigest()

    if actual_hash != metadata["sha256"]:
        raise ValueError(
            f"Checksum mismatch: {csv_path.name}"
        )

    with csv_path.open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)
        records = list(reader)

    expected_count = int(metadata["row_count"])

    if len(records) != expected_count:
        raise ValueError(
            f"Row count mismatch: {csv_path.name}"
        )

    for record in records:
        if record.get("batch_id") != metadata["batch_id"]:
            raise ValueError("Batch ID mismatch")

        if record.get("snapshot_date") != metadata["snapshot_date"]:
            raise ValueError("Snapshot date mismatch")

    print(
        f"Validated {csv_path.name}: "
        f"{len(records):,} records"
    )

    return metadata, records

#################################################################################################

##### CONVERT CSV RECORDS INTO JSON

def write_jsonl(records, output_path):
    """
    Write records as newline-delimited JSON.
    """

    with output_path.open(
        "w",
        encoding="utf-8"
    ) as file:

        for record in records:
            file.write(
                json.dumps(record, ensure_ascii=False) + "\n"
            )

    return output_path

##################################################################################################

##### CHECK WHETHER BATCH IS ALREADY LOADED

def get_batch_row_count(cursor, table_name, batch_id):
    """
    Count records belonging to a specific extraction batch.
    """

    cursor.execute(
        f"""
        SELECT COUNT(*)
        FROM {table_name}
        WHERE BATCH_ID = %s
        """,
        (batch_id,)
    )

    return cursor.fetchone()[0]

##############################################################################################

##### UPLOAD AND LOAD BATCH

def load_manifest(cursor, dataset_key, manifest_path):
    """
    Validate, upload, and load one extraction batch.
    """

    metadata, records = validate_manifest(manifest_path)

    if metadata["dataset_key"] != dataset_key:
        raise ValueError("Dataset key mismatch")

    batch_id = metadata["batch_id"]
    expected_count = int(metadata["row_count"])

    table_name = (
        f"{RAW_SCHEMA}.{TABLE_MAPPING[dataset_key]}"
    )

    existing_count = get_batch_row_count(
        cursor,
        table_name,
        batch_id
    )

    if existing_count == expected_count:
        print(f"Skipping previously loaded batch: {batch_id}")
        return

    if existing_count > 0:
        raise ValueError(
            f"Unexpected existing row count for batch {batch_id}"
        )

    stage_folder = f"{dataset_key}/{UUID(batch_id).hex}"

    with tempfile.TemporaryDirectory() as temp_directory:

        json_path = (
            Path(temp_directory) / f"{dataset_key}.jsonl"
        )

        write_jsonl(records, json_path)

        file_uri = f"file://{json_path.as_posix()}"

        cursor.execute(
            f"""
            PUT '{file_uri}'
            @{STAGE_NAME}/{stage_folder}/
            AUTO_COMPRESS = FALSE
            OVERWRITE = FALSE
            """
        )

        print("Upload result:", cursor.fetchall())

        cursor.execute(
            f"""
            COPY INTO {table_name}
                (
                    RAW_RECORD,
                    BATCH_ID,
                    SNAPSHOT_DATE,
                    STAGE_FILE
                )
            FROM (
                SELECT
                    $1,
                    $1:batch_id::VARCHAR,
                    $1:snapshot_date::DATE,
                    METADATA$FILENAME
                FROM
                    @{STAGE_NAME}/{stage_folder}/{dataset_key}.jsonl
            )
            ON_ERROR = 'ABORT_STATEMENT'
            """
        )

        print("Copy result:", cursor.fetchall())

    loaded_count = get_batch_row_count(
        cursor,
        table_name,
        batch_id
    )

    if loaded_count != expected_count:
        raise ValueError(
            f"Load validation failed. "
            f"Expected {expected_count}, "
            f"found {loaded_count}"
        )

    print(
        f"Successfully loaded {loaded_count:,} records "
        f"into {table_name}"
    )

#############################################################################################

##### CREATE MAIN FUNCTION

def main():

    parser = argparse.ArgumentParser(
        description="Load CMS data into Snowflake"
    )

    group = parser.add_mutually_exclusive_group(
        required=True
    )

    group.add_argument(
        "--dataset",
        choices=DATASETS.keys()
    )

    group.add_argument(
        "--all",
        action="store_true"
    )

    args = parser.parse_args()

    if args.all:
        selected_datasets = list(DATASETS.keys())
    else:
        selected_datasets = [args.dataset]

    with get_connection() as connection:

        with connection.cursor() as cursor:

            for dataset_key in selected_datasets:

                print(f"\nProcessing {dataset_key}")

                manifests = find_manifests(dataset_key)

                for manifest_path in manifests:

                    load_manifest(
                        cursor,
                        dataset_key,
                        manifest_path
                    )


if __name__ == "__main__":
    main()
