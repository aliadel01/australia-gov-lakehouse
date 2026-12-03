"""
Source File Registry
--------------------
A Delta table that tracks files retrieved from the Agor API.
Each file is identified by its file_id and its download status.

Flow (run_registry.py):
1. Create the registry table if it does not exist.
2. Fetch all resources from the API.
   - If the API call fails after all retries, stop the whole run.
   - If the API returns an empty resources list, stop the whole run.
3. For each resource:
   - Not in the registry: insert a record with status 'discovered',
     download the file, upload it to S3, update status to 'downloaded'.
   - In the registry but its last_modified changed: download the file again,
     upload it to the same S3 path (replaces the old file), update the record.
   - In the registry with status 'failed': try again in every run,
     even if last_modified did not change.
   - On error, update status to 'failed' and write the reason in error_message.
4. Mark files in the registry but missing from the API as 'removed'.
   This step runs only when the API returned at least one resource.

Registry: s3a://lakehouse/governance/source_file_registry
S3 path:  bronze/agor/raw/file_id=<id>/<file_name>


HTTP error handling layer
-------------------------
Scope: only fetch_resources() and download(). Every request goes through
with_retry(), and every failure is recorded in the registry.

Flow for one request:
1. Send the request with a timeout.
2. Call response.raise_for_status().
3. Decide by the result:

   2xx                       Success. Continue.
   3xx                       requests follows redirects. Too many redirects
                             -> failed, no retry.
   400, 401, 403, 404, 410   Our problem. No retry. Status = failed.
   other 4xx                 Same as above.
   408, 429                  Temporary. Retry.
   500, 502, 503, 504        Temporary. Retry.
   Timeout, ConnectionError  Temporary. Retry.
   Any other exception       (S3, disk, code bug) No retry. Status = failed.

Retry rules:
- Max 3 retries. Wait 2s, then 4s, then 8s.
- If the response has a Retry-After header (in seconds), wait that long
  instead.
- If the wait is bigger than MAX_WAIT_SECONDS, do not sleep.
  Status = failed, and the wait time is written in error_message.
- After the last retry fails, status = failed with the last error.
- If the response has a Retry-After header, wait that long instead.
  Both formats are supported: seconds (for example "30") and
  HTTP-date (for example "Wed, 21 Oct 2026 07:28:00 GMT").
  If the header is missing or not valid, use the normal backoff.
  
Recording:
- error_message starts with the HTTP status when there is one,
  for example "HTTP 404: <url>" or "HTTP 503 after 3 retries: <url>".
- For errors without a status: "Timeout after 3 retries: <url>".

Run-level rules (fetch_resources only):
- If the API call fails after all retries, stop the whole run.
- If the API returns an empty resources list, stop the whole run.
- mark_removed runs only when the list has at least one resource.

Not done yet:
- Long waits (for example Retry-After of one hour) need a separate
  scheduled job that retries failed files. We do not sleep for long
  inside this job because it wastes resources.
- Check that downloaded size equals Content-Length (partial downloads).
"""

import hashlib
import os
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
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

# HTTP error handling settings
MAX_RETRIES = 3
BACKOFF_SECONDS = (2, 4, 8)
MAX_WAIT_SECONDS = 60
RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}


class RequestFailed(Exception):
    """A request failed for good. The message goes to error_message."""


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


# HTTP error handling layer
def get_retry_after(response: requests.Response) -> int | None:
    """
    Return the retry delay in seconds.

    Handles:
    - Integer values (delay in seconds).
    - HTTP-date values (converts the remaining time to UTC seconds).
    - Missing or invalid values (returns None).
    """
    value = response.headers.get("Retry-After")
    
    if value is None:
        return None
    
    if value.isdigit():
        return int(value)

    try:
        value_dt = parsedate_to_datetime(value)
        if value_dt.tzinfo is None:
            return None
        value_dt = value_dt.astimezone(timezone.utc)
        return max(
            0,
            int((value_dt - datetime.now(timezone.utc)).total_seconds())
        )
    except (TypeError, ValueError, OverflowError):
        return None
            

def with_retry(action, url: str):
    """Run action(). Retry temporary errors. Raise RequestFailed otherwise."""
    for attempt in range(MAX_RETRIES + 1):
        retry_after = None
        try:
            return action()
        except requests.HTTPError as exc:
            status = exc.response.status_code
            if status not in RETRYABLE_STATUS:
                raise RequestFailed(f"HTTP {status}: {url}") from exc
            reason = f"HTTP {status}"
            retry_after = get_retry_after(exc.response)
        except (requests.Timeout, requests.ConnectionError) as exc:
            if isinstance(exc, requests.Timeout):
                reason = "Timeout"
            else:
                reason = "ConnectionError"
        except requests.TooManyRedirects as exc:
            raise RequestFailed(f"Too many redirects: {url}") from exc

        if attempt == MAX_RETRIES:
            raise RequestFailed(f"{reason} after {MAX_RETRIES} retries: {url}")

        wait = retry_after if retry_after is not None else BACKOFF_SECONDS[attempt]
        if wait > MAX_WAIT_SECONDS:
            raise RequestFailed(
                f"{reason}: wait of {wait}s is bigger than "
                f"max wait of {MAX_WAIT_SECONDS}s: {url}"
            )
        time.sleep(wait)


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
    def action() -> list[dict]:
        response = requests.get(API_URL, params={"id": DATASET_ID}, timeout=30)
        response.raise_for_status()
        return response.json()["result"]["resources"]

    resources = with_retry(action, API_URL)
    if not resources:
        raise RuntimeError("API returned no resources. Stopping the run.")
    return resources


def get_known_files(spark: SparkSession) -> dict[str, dict]:
    rows = (
        spark.read.format("delta").load(REGISTRY_PATH)
        .select("file_id", "last_modified", "status")
        .collect()
    )
    return {
        row.file_id: {"last_modified": row.last_modified, "status": row.status}
        for row in rows
    }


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
    def action() -> tuple[str, int]:
        sha256 = hashlib.sha256()
        size = 0
        with requests.get(url, stream=True, timeout=60) as response:
            response.raise_for_status()
            with open(dest, "wb") as f:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)
                    sha256.update(chunk)
                    size += len(chunk)
        return sha256.hexdigest(), size

    return with_retry(action, url)


# Step 3: download and upload a resource (new, changed, or failed before)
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
        update_row(spark, file_id, {
            "status": "failed",
            "error_message": f"{type(exc).__name__}: {exc}",
        })
        
    finally:
        temp_path.unlink(missing_ok=True)


# Step 4: files that are in the registry but not in the API anymore
def mark_removed(spark: SparkSession, known_ids: set[str], api_ids: set[str]) -> None:
    for file_id in known_ids - api_ids:
        update_row(spark, file_id, {"status": "removed"})


def main() -> None:
    spark = get_spark()
    try:
        s3 = boto3.client(
            "s3",
            endpoint_url=os.environ["S3_ENDPOINT"],
            aws_access_key_id=os.environ["S3_ACCESS_KEY"],
            aws_secret_access_key=os.environ["S3_SECRET_KEY"],
            region_name="us-east-1",
        )

        ensure_registry_table(spark)
        # If this fails, the run stops here and mark_removed never runs
        resources = fetch_resources()
        known = get_known_files(spark)

        for resource in resources:
            file_id = resource["id"]
            if file_id not in known:
                process_resource(spark, s3, resource, is_new=True)
            elif known[file_id]["last_modified"] != resource.get("last_modified"):
                process_resource(spark, s3, resource, is_new=False)
            elif known[file_id]["status"] == "failed":
                process_resource(spark, s3, resource, is_new=False)

        mark_removed(spark, set(known), {r["id"] for r in resources})
    finally:
        spark.stop()


if __name__ == "__main__":
    main()