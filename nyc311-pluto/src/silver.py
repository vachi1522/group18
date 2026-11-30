"""Run the DAT535 Silver stage; run with spark-submit silver.py"""

import findspark
findspark.init()

import os
import sys
import json
import shutil
import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

# Existing Bronze interface: use its batch discovery and marker functions.
from bronze import (
    latest_snapshot,
    load_nyc311,
    load_pluto,
    mark_nyc311_batch_as_processed,
    pending_nyc311_batches,
    read_csv,
)
# Silver modules: clean, validate, join, and write outputs.
from nyc311_cleaning1 import clean_nyc311_fields
from nyc311_cleaning2 import clean_nyc311_lifecycle
from pluto_cleaning import clean_pluto
from quality import (
    validate_nyc311_fields,
    validate_nyc311_lifecycle,
    validate_pluto,
    join_nyc_pluto,
    validate_joined_silver,
)

# Temporary columns used only for incremental processing
REQUEST_ID_COLUMN_NAME = "request_id"
BATCH_ID_COLUMN_NAME = "_bronze_batch_id"
BRONZE_QUERY_UNTIL_COLUMN_NAME = "bronze_query_until_utc"

DEFAULT_OUTPUT_DIR = "/home/ubuntu/spark-project-data/dev"
DEFAULT_SILVER_OUTPUT_DIR = os.path.join(DEFAULT_OUTPUT_DIR, "silver")
DEFAULT_QUARANTINE_OUTPUT_DIR = os.path.join(DEFAULT_OUTPUT_DIR, "quarantine")


def create_spark_session():
    """Create a Spark session with Parquet date/timestamp compatibility."""

    spark = (
        SparkSession.builder
        .appName("DAT535-NYC311-PLUTO-Silver")
        .master("spark://192.168.18.168:7077")
        .config("spark.driver.host", "192.168.18.168")
        .config("spark.cores.max", "12")
        .config("spark.executor.cores", "4")
        .config("spark.executor.memory", "6g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "32")
        .getOrCreate()
    )
    
    # Only show errors in the console
    spark.sparkContext.setLogLevel("ERROR")
    
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # Parquet date/timestamp compatibility
    spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
    spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")

    return spark


def get_query_until(csv_path):
    """Read query_until_utc from the manifest beside a Bronze CSV."""
    manifest_path = os.path.join(os.path.dirname(csv_path), "_manifest.json")
    if not os.path.isfile(manifest_path):
        raise FileNotFoundError(f"Bronze manifest not found: {manifest_path}")

    with open(manifest_path, "r", encoding="utf-8") as file:
        manifest = json.load(file)

    query_until = manifest.get("query_until_utc")
    if not query_until:
        raise ValueError(f"query_until_utc missing from {manifest_path}")
    return query_until


def add_query_until(dataframe, query_until):
    """Add the batch/snapshot capture boundary column to every row as a UTC timestamp."""
    return dataframe.withColumn(
        BRONZE_QUERY_UNTIL_COLUMN_NAME,
        F.to_timestamp(F.lit(query_until), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
    )


def prepare_pluto(pluto_raw):
    """Read and validate the PLUTO reference data."""
    pluto_cleaned = clean_pluto(pluto_raw)
    pluto_valid, quarantine = validate_pluto(pluto_cleaned)
    return pluto_valid, quarantine


def prepare_nyc311(nyc_raw):
    """Clean, validate and enrich one NYC 311 DataFrame."""
    nyc_cleaned_fields = clean_nyc311_fields(nyc_raw)
    nyc_valid_fields, fields_quarantine = validate_nyc311_fields(nyc_cleaned_fields)

    nyc_cleaned_lifecycle = clean_nyc311_lifecycle(nyc_valid_fields)
    nyc_valid, lifecycle_quarantine = validate_nyc311_lifecycle(nyc_cleaned_lifecycle)

    return nyc_valid, fields_quarantine, lifecycle_quarantine


def write_quarantines(fields_quarantine, lifecycle_quarantine, pluto_quarantine, output_dir):
    os.makedirs(output_dir, exist_ok=True)
    fields_quarantine.write.mode("overwrite").parquet(os.path.join(output_dir, "nyc311_fields"))
    lifecycle_quarantine.write.mode("overwrite").parquet(os.path.join(output_dir, "nyc311_lifecycle"))
    pluto_quarantine.write.mode("overwrite").parquet(os.path.join(output_dir, "pluto"))


def write_parquet_replace(dataframe, output_path):
    """Write to a temporary local directory, then replace the old dataset."""
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    temp_path = output_path + ".tmp"
    backup_path = output_path + ".backup"

    if os.path.exists(backup_path):
        shutil.rmtree(backup_path)

    if os.path.exists(temp_path):
        shutil.rmtree(temp_path)

    # Keep the current Silver intact until the new Parquet write succeeds.
    dataframe.write.mode("overwrite").parquet(temp_path)
    
    moved_old = False
    try:
        if os.path.exists(output_path):
            os.rename(output_path, backup_path)
            moved_old = True
        os.rename(temp_path, output_path)
    except Exception:
        if moved_old and os.path.exists(backup_path):
            if os.path.exists(output_path):
                shutil.rmtree(output_path)
            os.rename(backup_path, output_path) #reverting to backup in case of issue
        raise
    
    if os.path.exists(backup_path):
        shutil.rmtree(backup_path)


def union_frames(dataframes):
    """Union multiple DataFrame while allowing missing columns."""
    result = dataframes[0]
    for dataframe in dataframes[1:]:
        result = result.unionByName(dataframe, allowMissingColumns=True)
    return result


def pending_request_ids(cleaned_nyc, batch):
    """Capture IDs before validation, including IDs whose update is rejected."""
    query_until = batch["manifest"].get("query_until_utc")
    if not query_until:
        raise ValueError(f"query_until_utc missing from batch {batch['ingestion_id']}")

    return (
        cleaned_nyc
        .select(F.trim(F.col(REQUEST_ID_COLUMN_NAME).cast("string")).alias(REQUEST_ID_COLUMN_NAME))
        .filter(F.col(REQUEST_ID_COLUMN_NAME).isNotNull() & (F.col(REQUEST_ID_COLUMN_NAME) != ""))
        .distinct()
        .withColumn(BATCH_ID_COLUMN_NAME, F.lit(batch["ingestion_id"]))
        .withColumn(BRONZE_QUERY_UNTIL_COLUMN_NAME,
            F.to_timestamp(F.lit(query_until), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        )
    )
    

def mark_batches_older_than_snapshot_as_processed(snapshot_until):
    """Mark batches whose query window is already covered by the full snapshot."""
    for batch in pending_nyc311_batches():
        batch_until = batch["manifest"].get("query_until_utc")
        # Both values use the same UTC ISO format, so lexical ordering is chronological.
        if batch_until and batch_until <= snapshot_until:
            mark_nyc311_batch_as_processed(batch)


def run_silver(spark, nyc_path, pluto_path, silver_output_dir, quarantine_output_dir):
    """Run the Silver stage: read Bronze CSVs, clean, validate, join, and write outputs."""

    # if no path given, use the latest Bronze snapshot
    source_nyc_path = nyc_path or latest_snapshot("nyc311")
    
    nyc_snapshot_until = get_query_until(source_nyc_path)

    # 1. Read unchanged Bronze CSV files
    print("\n[1/10] Loading NYC311 & PLUTO data...", flush=True)

    nyc_raw = load_nyc311(spark, source_nyc_path)
    pluto_raw = load_pluto(spark, pluto_path)

    if not nyc_raw:
        raise FileNotFoundError("No NYC 311 snapshot found. Run Bronze --full first.")
    if not pluto_raw:
        raise FileNotFoundError("No PLUTO snapshot found. Run Bronze --full first.")

    # 2. Clean NYC, quarantine unusable rows
    print("[2/10] Cleaning NYC311 fields data...", flush=True)
    nyc, fields_quarantine, lifecycle_quarantine = prepare_nyc311(nyc_raw)

    # 3. Clean PLUTO, quarantine unusable/duplicate BBLs
    print("[4/10] Cleaning PLUTO data...", flush=True)
    pluto, pluto_quarantine = prepare_pluto(pluto_raw)

    # 5. Join NYC and PLUTO
    print("[5/10] Joining NYC311 & PLUTO...", flush=True)
    accepted_nyc_count = nyc.count()
    silver_df = join_nyc_pluto(nyc, pluto)

    print("[6/10] Validating Joined Silver...", flush=True)
    validate_joined_silver(silver_df, accepted_nyc_count)

    # Writes are intentionally after the validation gate.
    # IMPORTANT: overwrite replaces the destination directories.
    silver_output_path = os.path.join(silver_output_dir, "nyc311_enriched")

    print("[7/10] Writing Silver dataset...", flush=True)
    write_parquet_replace(silver_df, silver_output_path)
    
    print("[8/10] Writing Quarantine Dataset...")
    write_quarantines(fields_quarantine, lifecycle_quarantine, pluto_quarantine, quarantine_output_dir)
    
    # If a custom NYC CSV was given, it may not correspond to the latest snapshot.
    if nyc_path is None:
        mark_batches_older_than_snapshot_as_processed(nyc_snapshot_until)

    print("\nSilver saved:", silver_output_path)
    return 0


def run_silver_incremental(spark, pluto_path, silver_output_dir, quarantine_output_dir):
    """Merge pending batches, replacing a row only with a later captured version."""
    batches = pending_nyc311_batches()
    if not batches:
        print("No pending NYC 311 batches. Silver is unchanged.", flush=True)
        return 0

    silver_path = os.path.join(silver_output_dir, "nyc311_enriched")
    if not os.path.isdir(silver_path):
        raise FileNotFoundError("Silver does not exist. Run a full Silver build first.")

    pluto_raw = load_pluto(spark, pluto_path)
    pluto, pluto_quarantine = prepare_pluto(pluto_raw)

    batch_silvers = []
    fields_quarantines = []
    lifecycle_quarantines = []
    updated_id_frames = []

    for batch in batches:
        batch_id = batch["ingestion_id"]
        query_until = batch["manifest"].get("query_until_utc")
        if not query_until:
            raise ValueError(f"query_until_utc missing from batch {batch_id}")

        print(f"Reading batch {batch_id}...", flush=True)
        nyc_raw_batch = read_csv(spark, batch["csv_path"])
        nyc_cleaned_fields = clean_nyc311_fields(nyc_raw_batch)

        # Collect IDs before validation so an invalid newer version can remove a stale row.
        updated_id_frames.append(pending_request_ids(nyc_cleaned_fields, batch))

        accepted, fields_quarantine = validate_nyc311_fields(nyc_cleaned_fields)
        accepted = clean_nyc311_lifecycle(accepted)
        accepted, lifecycle_quarantine = validate_nyc311_lifecycle(accepted)

        accepted_count = accepted.count()
        batch_silver = join_nyc_pluto(accepted, pluto)
        validate_joined_silver(batch_silver, accepted_count)
        batch_silver = (
            add_query_until(batch_silver, query_until)
            .withColumn(BATCH_ID_COLUMN_NAME, F.lit(batch_id))
        )

        batch_silvers.append(batch_silver)
        fields_quarantines.append(fields_quarantine)
        lifecycle_quarantines.append(lifecycle_quarantine)

    # Select the latest pending batch for each request, using query_until_utc.
    all_updated_ids = union_frames(updated_id_frames)
    latest_window = Window.partitionBy(REQUEST_ID_COLUMN_NAME).orderBy(
        F.col(BRONZE_QUERY_UNTIL_COLUMN_NAME).desc(),
        F.col(BATCH_ID_COLUMN_NAME).desc(),
    )
    latest_updates = (
        all_updated_ids
        .withColumn("_rank", F.row_number().over(latest_window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

    existing_silver = spark.read.parquet(silver_path)
    if REQUEST_ID_COLUMN_NAME not in existing_silver.columns:
        raise ValueError(f"Existing Silver is missing {REQUEST_ID_COLUMN_NAME}. Run --full first.")
    if BRONZE_QUERY_UNTIL_COLUMN_NAME not in existing_silver.columns:
        raise ValueError(
            f"Existing Silver is missing {BRONZE_QUERY_UNTIL_COLUMN_NAME}. "
            "Rebuild Silver once from a full snapshot before using --incremental."
        )

    existing_silver = (
        existing_silver
        .withColumn(REQUEST_ID_COLUMN_NAME, F.trim(F.col(REQUEST_ID_COLUMN_NAME).cast("string")))
        .withColumn(BRONZE_QUERY_UNTIL_COLUMN_NAME, F.to_timestamp(F.col(BRONZE_QUERY_UNTIL_COLUMN_NAME)))
    )
    existing_versions = existing_silver.groupBy(REQUEST_ID_COLUMN_NAME).agg(
        F.max(BRONZE_QUERY_UNTIL_COLUMN_NAME).alias("_existing_query_until")
    )

    # Ignore late/older batches: only keep incoming versions newer than Silver.
    newer_updates = (
        latest_updates
        .join(existing_versions, on=REQUEST_ID_COLUMN_NAME, how="left")
        .filter(
            F.col("_existing_query_until").isNull()
            | (F.col(BRONZE_QUERY_UNTIL_COLUMN_NAME) > F.col("_existing_query_until"))
        )
        .select(REQUEST_ID_COLUMN_NAME, BATCH_ID_COLUMN_NAME)
        .distinct()
    )

    all_batch_silver = union_frames(batch_silvers).withColumn(
        REQUEST_ID_COLUMN_NAME, F.trim(F.col(REQUEST_ID_COLUMN_NAME).cast("string"))
    )
    new_silver = (
        all_batch_silver
        .join(newer_updates, on=[REQUEST_ID_COLUMN_NAME, BATCH_ID_COLUMN_NAME], how="inner")
        .drop(F.col(BATCH_ID_COLUMN_NAME))
    )

    ids_to_replace = newer_updates.select(REQUEST_ID_COLUMN_NAME).distinct()
    unchanged_silver = existing_silver.join(
        ids_to_replace, on=REQUEST_ID_COLUMN_NAME, how="left_anti"
    )
    merged_silver = unchanged_silver.unionByName(
        new_silver, allowMissingColumns=True
    )

    expected_count = unchanged_silver.count() + new_silver.count()
    validate_joined_silver(merged_silver, expected_count)

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    run_quarantine_dir = os.path.join(
        quarantine_output_dir, f"incremental_{run_id}"
    )

    print("Writing updated Silver...", flush=True)
    write_parquet_replace(merged_silver, silver_path)
    write_quarantines(
        union_frames(fields_quarantines),
        union_frames(lifecycle_quarantines),
        pluto_quarantine,
        run_quarantine_dir,
    )

    # A batch is marked only after both Silver and quarantine outputs succeed.
    for batch in batches:
        mark_nyc311_batch_as_processed(batch)

    print(f"Silver updated. Processed {len(batches)} batch(es).", flush=True)
    return 0


def main(argv=None):
    """Run the Silver stage with command-line arguments for input/output paths."""

    parser = argparse.ArgumentParser(description="NYC 311 + PLUTO Silver")
    parser.add_argument("--nyc", help="Path to the NYC311 data", default=None)
    parser.add_argument("--pluto", help="Path to the PLUTO data", default=None)
    parser.add_argument("--output", help="Path to the output directory", default=DEFAULT_SILVER_OUTPUT_DIR)
    parser.add_argument("--quarantine-output", help="Path to the quarantine output directory", default=DEFAULT_QUARANTINE_OUTPUT_DIR)
    parser.add_argument("--incremental", action="store_true", help="Process pending Bronze batches and merge them into Silver")
    args = parser.parse_args(argv)

    spark = None
    try:
        spark = create_spark_session()
        
        silver_output_dir = os.path.normpath(args.output)
        quarantine_output_dir = os.path.normpath(args.quarantine_output)
                
        if args.incremental:
            return run_silver_incremental(spark, args.pluto, silver_output_dir, quarantine_output_dir)
        else:
            return run_silver(spark, args.nyc, args.pluto, silver_output_dir, quarantine_output_dir)
        
    
    except Exception as error:
        print(f"\nERROR: Silver stage failed: {error}", flush=True)
        return 1
    
    finally:
        if spark is not None:
            spark.stop()
            print("Spark session stopped.", flush=True)


if __name__ == "__main__":
    sys.exit(main())