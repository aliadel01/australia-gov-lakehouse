"""
Source File Registry
--------------------
A Delta table that tracks files retrieved from the Agor API.
Each file is identified by its file_id and its download status.

Flow (run_registry.py):
1. Create the registry table if it does not exist.
2. Fetch all resources from the API.
3. For each resource:
   - Not in the registry: insert a record with status 'discovered',
     download the file, upload it to S3, update status to 'downloaded'.
   - In the registry but its last_modified changed: download the file again,
     upload it to the same S3 path (replaces the old file), update the record.
   - On error, update status to 'failed'.
4. Mark files in the registry but missing from the API as 'removed'.

Registry: s3a://lakehouse/governance/source_file_registry
S3 path:  bronze/agor/raw/file_id=<id>/<file_name>
"""

import hashlib
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pyspark.sql.functions as F
import requests
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, LongType, StringType, TimestampType

DATASET_ID = "c77cface-69aa-4dd0-b99f-b065dc33c8e6"
API_URL = "https://data.gov.au/data/api/3/action/package_show"
BUCKET = "lakehouse"
REGISTRY_PATH = f"s3a://{BUCKET}/governance/source_file_registry"
TEMP_DIR = Path("/data/landing")


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("oar-registry")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def now() -> datetime:
    return datetime.now(timezone.utc)


# Step 1: create the empty registry table if it does not exist
def ensure_registry_table(spark: SparkSession) -> None:
    (
        DeltaTable.createIfNotExists(spark)
        .location(REGISTRY_PATH)
        .addColumn("file_id", StringType(), nullable=False)
        .addColumn("file_name", StringType(), nullable=False)
        .addColumn("source_url", StringType(), nullable=False)
        .addColumn("raw_description", StringType())
        .addColumn("status", StringType(), nullable=False)
        .addColumn("discovered_at", TimestampType(), nullable=False)
        .addColumn("downloaded_at", TimestampType())
        .addColumn("source_size_bytes", LongType())
        .addColumn("actual_size_bytes", LongType())
        .addColumn("sha256", StringType())
        .addColumn("error_message", StringType())
        .addColumn("snapshot_date", DateType())
        .addColumn("encoding", StringType())
        .addColumn("last_modified", StringType())
        .execute()
    )


# Step 2: get all resources from the API
def fetch_resources() -> list[dict]:
    response = requests.get(API_URL, params={"id": DATASET_ID}, timeout=30)
    return response.json()["result"]["resources"]


def get_known_files(spark: SparkSession) -> dict[str, str | None]:
    rows = (
        spark.read.format("delta").load(REGISTRY_PATH)
        .select("file_id", "last_modified")
        .collect()
    )
    return {row.file_id: row.last_modified for row in rows}


def insert_discovered(spark: SparkSession, resource: dict, file_name: str) -> None:
    schema = spark.read.format("delta").load(REGISTRY_PATH).schema
    row = {
        "file_id": resource["id"],
        "file_name": file_name,
        "source_url": resource["url"],
        "raw_description": resource.get("description"),
        "status": "discovered",
        "discovered_at": now(),
        "source_size_bytes": resource.get("size"),
        "last_modified": resource.get("last_modified"),
    }
    spark.createDataFrame([row], schema).write.format("delta").mode("append").save(
        REGISTRY_PATH
    )


def update_row(spark: SparkSession, file_id: str, values: dict) -> None:
    DeltaTable.forPath(spark, REGISTRY_PATH).update(
        condition=F.col("file_id") == file_id,
        set={name: F.lit(value) for name, value in values.items()},
    )


def download(url: str, dest: Path) -> tuple[str, int]:
    sha256 = hashlib.sha256()
    size = 0
    with requests.get(url, stream=True, timeout=60) as response:
        with open(dest, "wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
                sha256.update(chunk)
                size += len(chunk)
    return sha256.hexdigest(), size


# Step 3: download and upload a resource (new, or its last_modified changed)
def process_resource(spark: SparkSession, s3, resource: dict, is_new: bool) -> None:
    file_id = resource["id"]
    file_name = resource["url"].rsplit("/", 1)[-1]
    temp_path = TEMP_DIR / file_id

    if is_new:
        insert_discovered(spark, resource, file_name)
    else:
        update_row(spark, file_id, {
            "status": "discovered",
            "last_modified": resource.get("last_modified"),
        })
        
    try:
        sha256, size = download(resource["url"], temp_path)
        # Same S3 key every time, so the new file replaces the old one
        s3.upload_file(
            str(temp_path), BUCKET,
            f"bronze/agor/raw/file_id={file_id}/{file_name}",
        )
        update_row(spark, file_id, {
            "status": "downloaded",
            "downloaded_at": now(),
            "sha256": sha256,
            "actual_size_bytes": size,
            "last_modified": resource.get("last_modified"),
        })
    except Exception as exc:
        update_row(spark, file_id, {"status": "failed", "error_message": str(exc)})
    finally:
        temp_path.unlink(missing_ok=True)


# Step 4: files that are in the registry but not in the API anymore
def mark_removed(spark: SparkSession, known_ids: set[str], api_ids: set[str]) -> None:
    for file_id in known_ids - api_ids:
        update_row(spark, file_id, {"status": "removed"})


def main() -> None:
    spark = get_spark()
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )

    ensure_registry_table(spark)
    resources = fetch_resources()
    known = get_known_files(spark)

    for resource in resources:
        file_id = resource["id"]
        if file_id not in known:
            process_resource(spark, s3, resource, is_new=True)
        elif known[file_id] != resource.get("last_modified"):
            process_resource(spark, s3, resource, is_new=False)

    mark_removed(spark, set(known), {r["id"] for r in resources})
    spark.stop()


if __name__ == "__main__":
    main()