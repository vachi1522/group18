"""Run the DAT535 Bronze stage; run with spark-submit bronze.py"""

import os
import sys
import argparse
import csv
import json
import glob
import hashlib
import requests

from datetime import datetime, timezone, timedelta

BRONZE_DIR = os.path.join("/home/ubuntu/spark-project-data", "bronze")
#NYC311_CSV = os.path.join(BRONZE_DIR, "nyc311", "nyc311_2020_present.csv")
PLUTO_CSV = os.path.join(BRONZE_DIR, "pluto", "pluto.csv")

# API settings
DOMAIN = "https://data.cityofnewyork.us"
DATASETS = {"nyc311": "erm2-nwe9", "pluto": "64uk-42ks"}
WATERMARK_FILE = os.path.join(BRONZE_DIR, "nyc311", "_state", "watermark.json")
OVERLAP_MINUTES = 10
csv.field_size_limit(sys.maxsize)  # some 311 text fields are very long


def format_utc(dt):
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


# Full download
def ingest_full(name):
    """Download the full CSV of one dataset into bronze/<name>/snapshots/snapshot=<date>/
    and write a receipt (_manifest.json) with row / column count and SHA-256 checksum."""
    
    started_at = datetime.now(timezone.utc).replace(microsecond=0)
    out_dir = os.path.join(BRONZE_DIR, name, "snapshots", f"snapshot={format_utc(started_at)}")
    out_file = os.path.join(out_dir, f"{name}.csv")
    out_manifest = os.path.join(out_dir, "_manifest.json")
    os.makedirs(out_dir, exist_ok=True)
    
    headers = {
        "Accept": "text/csv"
    }
        
    # Check for Socrata App Token
    APP_TOKEN = os.getenv("SOCRATA_APP_TOKEN")
    if APP_TOKEN:
        headers["X-App-Token"] = APP_TOKEN
    else:
        print("SOCRATA_APP_TOKEN is missing. Downloading full dataset without token.")

    # Construct the Socrata API URL
    url = f"{DOMAIN}/api/v3/views/{DATASETS[name]}/export.csv"
    
    # Download to .part first, rename only when complete
    print(f"[{name}] downloading {url}", flush=True)
    temp_out_file = out_file + ".part"
    try:
        with requests.get(url, headers=headers, stream=True, timeout=(30, 600)) as response:
            response.raise_for_status()
            
            content_type = response.headers.get("Content-Type", "").lower()
            if "csv" not in content_type:
                raise RuntimeError(f"Unexpected response format: {content_type}")
            
            with open(temp_out_file, "wb") as f:
                for chunk in response.iter_content(chunk_size=1 << 20):
                    f.write(chunk)
        
        if os.path.getsize(temp_out_file) == 0:
            raise RuntimeError("Empty CSV response.")
        
        # Rename only after successful download and validation
        os.replace(temp_out_file, out_file)
    
    except Exception:
        if os.path.exists(temp_out_file):
            os.remove(temp_out_file)
        raise

    # Receipt: checksum + number of rows / columns
    sha256 = get_sha256(out_file)
    with open(out_file, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        row_count = sum(1 for _ in reader)
        column_count = len(header)
    print(f"[{name}] done: {row_count:,} rows", flush=True)
    
    # Write manifest
    create_manifest(out_manifest, name, url, out_file, started_at, row_count, column_count, sha256, "full", None, started_at.strftime("%Y-%m-%dT%H:%M:%SZ"))

    # Incremental downloads (batches) will continue from this time
    if name == "nyc311":
        os.makedirs(os.path.dirname(WATERMARK_FILE), exist_ok=True)
        with open(WATERMARK_FILE, "w") as f:
            json.dump({"watermark_utc": started_at.strftime("%Y-%m-%dT%H:%M:%SZ")}, f, indent=2)


def get_sha256(file_path):
    """Return the SHA-256 checksum of a file."""
    sha = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            sha.update(chunk)
    return sha.hexdigest()


def create_manifest(out_manifest, name, url, out_file, started_at, row_count, column_count, sha256, ingestion_type, query_from_utc, query_until_utc):
    with open(out_manifest, "w") as f:
        json.dump({
            "dataset_name": name,
            "dataset_id": DATASETS[name],
            "url": url,
            
            "ingestion_id": format_utc(started_at),
            "ingestion_type": ingestion_type,
            "ingestion_timestamp_utc": started_at.strftime("%Y-%m-%dT%H:%M:%SZ"), # timestamp of the download
            
            "query_from_utc": query_from_utc,
            "query_until_utc": query_until_utc,
            
            "file_format": "csv",
            "row_count": row_count,
            "column_count": column_count,
            "file_size_bytes": os.path.getsize(out_file),
            "sha256": sha256,
        }, f, indent=2)


# Incremental download
def ingest_incremental_nyc311():
    
    name = "nyc311"
    started_at = datetime.now(timezone.utc).replace(microsecond=0)
    out_dir = os.path.join(BRONZE_DIR, name, "batches", f"batch={format_utc(started_at)}")
    out_file = os.path.join(out_dir, f"{name}.csv")
    out_manifest = os.path.join(out_dir, "_manifest.json")
    os.makedirs(out_dir, exist_ok=True)
    
    # Check for Socrata App Token
    APP_TOKEN = os.getenv("SOCRATA_APP_TOKEN")
    if not APP_TOKEN:
        raise ValueError("SOCRATA_APP_TOKEN is missing. Set your Socrata App Token first for batches.")
    
    headers = {
        "X-App-Token": APP_TOKEN,
        "Accept": "text/csv"
    }
    
    # Load previous watermark
    if not os.path.exists(WATERMARK_FILE):
        raise FileNotFoundError(f"Watermark file not found: {WATERMARK_FILE}. Run a successful full NYC311 ingestion first.")

    # Load previous watermark
    with open(WATERMARK_FILE, "r", encoding="utf-8") as f:
        state = json.load(f)
        watermark = state["watermark_utc"]
        print("Previous watermark:", watermark)
    watermark_datetime = datetime.fromisoformat(watermark.replace("Z", "+00:00"))
    query_from = (watermark_datetime - timedelta(minutes=OVERLAP_MINUTES)).strftime("%Y-%m-%dT%H:%M:%SZ")
    query_until = started_at.strftime("%Y-%m-%dT%H:%M:%SZ")
    
    # Construct the Socrata API URL
    url = f"{DOMAIN}/api/v3/views/{DATASETS[name]}/export.csv"
    
    soql_query = f"""
    SELECT *
    WHERE :updated_at >= '{query_from}'
    AND :updated_at <= '{query_until}'
    ORDER BY :updated_at ASC, :id ASC
    """.strip()
    
    # Download to .part first, rename only when complete
    print(f"[{name}] downloading {url}", flush=True)
    temp_out_file = out_file + ".part"
    try:
        with requests.get(
            url,
            headers=headers,
            params={
                "query": soql_query
            },
            stream=True,
            timeout=(30, 600)
        ) as response:

            response.raise_for_status()
            
            content_type = response.headers.get("Content-Type", "").lower()
            if "csv" not in content_type:
                raise RuntimeError(f"Unexpected response format: {content_type}")

            # Stream CSV directly to disk
            with open(temp_out_file, "wb") as f:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)

        if os.path.getsize(temp_out_file) == 0:
            raise RuntimeError("Empty CSV response.")

        # Rename only after successful download and validation
        os.replace(temp_out_file, out_file)

    except Exception:
        if os.path.exists(temp_out_file):
            os.remove(temp_out_file)
        raise
    
    # Receipt: checksum + number of rows / columns
    sha256 = get_sha256(out_file)
    with open(out_file, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        row_count = sum(1 for _ in reader)
        column_count = len(header)
    print(f"[{name}] done: {row_count:,} rows", flush=True)
    
    # Write manifest
    create_manifest(out_manifest, name, url, out_file, started_at, row_count, column_count, sha256, "incremental", query_from, query_until)
    
    # Update the watermark to the current time, next incremental download will continue from this time
    if name == "nyc311":
        os.makedirs(os.path.dirname(WATERMARK_FILE), exist_ok=True)
        with open(WATERMARK_FILE, "w") as f:
            json.dump({"watermark_utc": started_at.strftime("%Y-%m-%dT%H:%M:%SZ")}, f, indent=2)


def pending_nyc311_batches():
    """
    Return all successfully downloaded NYC 311 batches
    that have not yet been processed by Silver.
    """
    pattern = os.path.join(
        BRONZE_DIR,
        "nyc311",
        "batches",
        "batch=*",
        "_manifest.json"
    )

    manifests = sorted(glob.glob(pattern))
    pending = []

    for manifest_path in manifests:
        batch_dir = os.path.dirname(manifest_path)

        csv_path = os.path.join(batch_dir, "nyc311.csv")
        processed_marker = os.path.join(
            batch_dir,
            "_silver_processed.json"
        )

        # Ignore incomplete batches
        if not os.path.isfile(csv_path):
            continue

        # Ignore batches already processed by Silver
        if os.path.isfile(processed_marker):
            continue

        with open(manifest_path, "r", encoding="utf-8") as f:
            manifest = json.load(f)

        if manifest.get("ingestion_type") != "incremental":
            continue

        pending.append({
            "batch_dir": batch_dir,
            "csv_path": csv_path,
            "ingestion_id": manifest["ingestion_id"],
            "manifest": manifest
        })

    return pending


def mark_nyc311_batch_as_processed(batch):
    """
    Mark a batch as processed only after Silver successfully
    commits the corresponding updates.
    """
    marker_path = os.path.join(
        batch["batch_dir"],
        "_silver_processed.json"
    )

    temp_path = marker_path + ".part"

    with open(temp_path, "w", encoding="utf-8") as f:
        json.dump({
            "ingestion_id": batch["ingestion_id"],
            "processed_at_utc": datetime.now(timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
        }, f, indent=2)

    os.replace(temp_path, marker_path)


def read_csv(spark, path):
    """Read raw CSV fields as strings, as in the DAT535 notebooks."""
    
    if not path:
        raise ValueError(f"A Bronze path is missing.")
    
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .option("escape", '"')
        .csv(path)
    )


# find the newest downloaded snapshot =====
def latest_snapshot(name):
    """Newest snapshot that has a receipt, or None."""
    manifests = sorted(glob.glob(os.path.join(BRONZE_DIR, name, "snapshots", "snapshot=*", "_manifest.json")))
    return os.path.join(os.path.dirname(manifests[-1]), f"{name}.csv") if manifests else None


# read newest snapshot, fall back to old file =====
def load_nyc311(spark, path=None):
    return read_csv(spark, path or latest_snapshot("nyc311"))

def load_pluto(spark, path=None):
    return read_csv(spark, path or latest_snapshot("pluto") or PLUTO_CSV)


# run with "python bronze.py --full" to download the full datasets
def main(args=None):
    """Run the Bronze stage with command-line arguments to download full datasets NYC 311 and PLUTO or incremental NYC 311."""
    
    parser = argparse.ArgumentParser(description="NYC 311 + PLUTO Bronze Layer")
    
    group = parser.add_mutually_exclusive_group(required=False)
    
    group.add_argument("--full", action="store_true", help="Full download of NYC 311 + PLUTO")
    group.add_argument("--incremental", action="store_true", help="Incremental download of NYC 311")
    args = parser.parse_args(args)
    
    if args.full:
        for name in DATASETS:
            ingest_full(name)
    elif args.incremental:
        ingest_incremental_nyc311()
    
    return 0

if __name__ == "__main__":
    sys.exit(main())
