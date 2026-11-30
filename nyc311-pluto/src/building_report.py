"""Operational use case (Q6): a building report for one property.

Given a BBL, return that tax lot's 311 history from the existing Gold tables:
how many requests it receives, which problems keep coming back, and how it
compares with similar properties. This serves ONE request at a time
("Should I rent this apartment?", "Should an inspector visit this building?")
instead of analysing the whole city.

Reads only Gold (no Silver, no recomputation). Each table is filtered on
`bbl`, so Spark pushes the filter down to the Parquet reader.

Usage (on the master VM, inside ~/spark-env):
    python building_report.py --bbl 3012340056
    python building_report.py --example          # picks a flagged property
    python building_report.py --bbl 3012340056 --json report.json
    python building_report.py --bbl ... --gold /home/ubuntu/spark-project-data/prod/gold
"""
import findspark
findspark.init()

import argparse
import json
import os
import re
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

#from gold import create_spark_session

DEFAULT_GOLD_DIR = os.path.join(
    os.environ.get("DAT535_OUTPUT_DIR", "/home/ubuntu/spark-project-data/dev"), "gold"
)
BBL_PATTERN = re.compile(r"^[1-5][0-9]{9}$")   # same rule as Silver

LAND_USE = {
    "1": "One & two family", "2": "Multi-family walk-up", "3": "Multi-family elevator",
    "4": "Mixed residential & commercial", "5": "Commercial & office",
    "6": "Industrial & manufacturing", "7": "Transportation & utility",
    "8": "Public facilities & institutions", "9": "Open space & outdoor recreation",
    "10": "Parking facilities", "11": "Vacant land",
}


def create_spark_session(app_name="DAT535-NYC311-PLUTO-Gold-Building-Report", cores_max="12"):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("spark://192.168.18.168:7077")
        .config("spark.driver.host", "192.168.18.168")
        .config("spark.cores.max", cores_max)
        .config("spark.executor.cores", "4")
        .config("spark.executor.memory", "6g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "32")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
    spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
    return spark


def _one_row(df):
    """Return the single row as a dict, or None."""
    rows = df.limit(1).collect()
    return rows[0].asDict() if rows else None


def _clean(value):
    """Make Spark values JSON-friendly (timestamps, decimals)."""
    if value is None or isinstance(value, (int, float, str, bool)):
        return value
    return str(value)


def pick_example_bbl(spark, gold_dir):
    """A flagged property with many requests: a good demo case."""
    peer = spark.read.parquet(f"{gold_dir}/property_peer_comparison")
    row = _one_row(
        peer.filter(F.col("is_unusually_high"))
        .orderBy(F.desc("total_requests"))
        .select("bbl")
    )
    if row is None:
        raise SystemExit("No flagged property found in Gold.")
    return row["bbl"]


def building_report(spark, gold_dir, bbl):
    """Build the report for one BBL from the four property-level Gold tables."""
    if not BBL_PATTERN.match(bbl):
        raise ValueError(f"Invalid BBL '{bbl}': expected 10 digits, borough 1-5.")

    read = lambda name: spark.read.parquet(f"{gold_dir}/{name}").filter(F.col("bbl") == bbl)

    profile = _one_row(read("property_profile"))
    if profile is None:
        return {"bbl": bbl, "found": False,
                "message": "No 311 request since 2020 is linked to this tax lot."}

    peer = _one_row(read("property_peer_comparison"))
    summary = _one_row(read("property_repeat_summary"))
    problems = [
        r.asDict() for r in read("property_repeat_problems")
        .orderBy(F.desc("request_count"))
        .select("complaint_type", "request_count", "active_months",
                "first_request", "last_request", "span_days")
        .collect()
    ]

    report = {
        "bbl": bbl,
        "found": True,
        "property": {
            "borough": profile["borough"],
            "land_use": LAND_USE.get(str(profile["land_use"]), profile["land_use"]),
            "building_class": profile["building_class"],
            "residential_units": profile["residential_units"],
            "year_built": profile["year_built"],
        },
        "activity": {
            "total_requests": profile["total_requests"],
            "requests_per_residential_unit": profile["requests_per_res_unit"],
            "complaint_types": profile["unique_complaint_types"],
            "agencies": profile["unique_agencies"],
            "active_months": profile["active_months"],
            "first_request": profile["first_request"],
            "last_request": profile["last_request"],
            "avg_resolution_hours": profile["avg_resolution_hours"],
        },
        "peer_comparison": None if peer is None else {
            "peer_group": f"{peer['peer_borough']} / land use {peer['peer_land_use']}"
                          f" / {peer['unit_band']} units",
            "peer_properties": peer["peer_properties"],
            "peer_median_requests": peer["peer_median_requests"],
            "peer_p90_requests": peer["peer_p90_requests"],
            "percentile_in_group": peer["peer_percentile"],
            "activity_ratio": peer["activity_ratio"],
            "unusually_high": bool(peer["is_unusually_high"]),
        },
        "repeated_problems": {
            "count": 0 if summary is None else summary["repeated_problem_types"],
            "share_of_requests_pct": None if summary is None else summary["repeat_share"],
            "longest_span_days": None if summary is None else summary["longest_span_days"],
            "problems": problems,
        },
    }
    return json.loads(json.dumps(report, default=_clean))


def format_report(r):
    """Human-readable text version of the report."""
    if not r["found"]:
        return f"BBL {r['bbl']}: {r['message']}"
    p, a, pc, rp = r["property"], r["activity"], r["peer_comparison"], r["repeated_problems"]
    lines = [
        f"BUILDING REPORT  BBL {r['bbl']}",
        f"  {p['borough']}, {p['land_use']}, class {p['building_class']}, "
        f"{p['residential_units']} residential units, built {p['year_built']}",
        f"  311 requests since 2020: {a['total_requests']} "
        f"({a['requests_per_residential_unit']} per unit), "
        f"{a['complaint_types']} complaint types, {a['agencies']} agencies, "
        f"active in {a['active_months']} months",
        f"  Average resolution time: {a['avg_resolution_hours']} h",
    ]
    if pc:
        flag = "UNUSUALLY HIGH" if pc["unusually_high"] else "within normal range"
        lines.append(
            f"  Compared with {pc['peer_properties']} similar properties ({pc['peer_group']}):"
            f" percentile {pc['percentile_in_group']}, {pc['activity_ratio']}x the median"
            f" ({pc['peer_median_requests']} requests) -> {flag}"
        )
    lines.append(f"  Repeated problems: {rp['count']}"
                 + (f" ({rp['share_of_requests_pct']} % of its requests,"
                    f" longest span {rp['longest_span_days']} days)" if rp["count"] else ""))
    for prob in rp["problems"][:5]:
        lines.append(f"    - {prob['complaint_type']}: {prob['request_count']} requests"
                     f" in {prob['active_months']} months")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Building report for one BBL (Q6).")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--bbl", help="10-digit Borough-Block-Lot number")
    group.add_argument("--example", action="store_true",
                       help="pick a flagged property automatically")
    parser.add_argument("--gold", default=DEFAULT_GOLD_DIR, help="Gold directory")
    parser.add_argument("--json", help="also write the report to this JSON file")
    args = parser.parse_args(argv)

    spark = None
    try:
        spark = create_spark_session("DAT535-Building-Report")
        bbl = args.bbl or pick_example_bbl(spark, args.gold)
        start = time.time()
        report = building_report(spark, args.gold, bbl)
        elapsed = time.time() - start
        print(format_report(report))
        print(f"\n(answered in {elapsed:.1f} s from Gold: {args.gold})")
        if args.json:
            with open(args.json, "w") as fh:
                json.dump(report, fh, indent=2)
            print(f"JSON written to {args.json}")
    except ValueError as err:
        print(f"ERROR: {err}")
        sys.exit(2)
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()

