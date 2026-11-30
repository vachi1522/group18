"""
NYC 311 + PLUTO Pipeline Orchestrator

Usage:
    python pipeline.py

Execution order:
    1. Silver
    2. Gold
"""

import os
import sys
import time
import argparse


# --------------------------------------------------
# Configuration
# --------------------------------------------------

# Directory containing pipeline.py, silver.py and gold.py (+ gold1.py, gold2.py)
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


# --------------------------------------------------
# Execute a pipeline stage
# --------------------------------------------------

def run_stage(stage_name, module, argv=None):

    print("\n" + "=" * 60)
    print(f"RUNNING {stage_name.upper()} LAYER")
    print("=" * 60)

    stage_main = getattr(module, "main", None)

    if not callable(stage_main):
        print(f"ERROR: {stage_name}.py must define a main() function.")
        return "failed", 0.0

    started_at = time.perf_counter()
    try:
        # Ensure execution from the script directory
        os.chdir(SCRIPT_DIR) 

        result = stage_main(argv)

        if result is None or result == 0 or result == "success":
            print(f"\n{stage_name.title()} completed successfully in {time.perf_counter() - started_at:.2f} seconds.")
            return "success", time.perf_counter() - started_at
        else:
            print(f"\nERROR: {stage_name.title()} returned failure: {result} (elapsed: {time.perf_counter() - started_at:.2f} seconds)")
            return "failed", time.perf_counter() - started_at

    except SystemExit as error:

        if error.code is None or error.code == 0:
            print(f"\n{stage_name.title()} completed successfully in {time.perf_counter() - started_at:.2f} seconds.")
            return "success", time.perf_counter() - started_at
        else:
            print(f"\nERROR: {stage_name.title()} exited with exit code: {error.code} (elapsed: {time.perf_counter() - started_at:.2f} seconds)")
            return "failed", time.perf_counter() - started_at

    except Exception as error:

        print(f"\nERROR: {stage_name.title()} failed: {error} (elapsed: {time.perf_counter() - started_at:.2f} seconds)")
        return "failed", time.perf_counter() - started_at


# --------------------------------------------------
# Main pipeline
# --------------------------------------------------

def main(argv=None):
    
    parser = argparse.ArgumentParser(description="NYC 311 + PLUTO Pipeline")
    group = parser.add_mutually_exclusive_group()
    
    group.add_argument(
        "--full",
        action="store_true",
        help="Run full Bronze ingestion, Silver and Gold"
    )

    group.add_argument(
        "--incremental",
        action="store_true",
        help="Run incremental Bronze ingestion, Silver and Gold"
    )
    args = parser.parse_args(argv)
    
    # Choose if we are using the dev or prod output directory. (Dev by default)
    # DAT535_OUTPUT_DIR is an environment variable set by the GitHub Actions workflow (.yml files)
    output_dir = os.path.normpath(
        os.environ.get(
            "DAT535_OUTPUT_DIR",
            "/home/ubuntu/spark-project-data/dev"
        )
    )
    
    print(f"\nDAT535_OUTPUT_DIR: {os.environ.get('DAT535_OUTPUT_DIR')}", flush=True)
    print(f"Pipeline output directory: {output_dir}", flush=True)
    print(f"\n", flush=True)
    
    print("[DEV ENVIRONMENT]" if output_dir=="/home/ubuntu/spark-project-data/dev" else ("[PROD ENVIRONMENT]" if output_dir=="/home/ubuntu/spark-project-data/prod" else "[UNKNOWN ENVIRONMENT]"), flush=True)
    
    # Paths shared to pipeline stages
    silver_output_dir = os.path.join(output_dir, "silver")
    gold_input_path = os.path.join(silver_output_dir, "nyc311_enriched")
    quarantine_output_dir = os.path.join(output_dir, "quarantine")
    gold_output_dir = os.path.join(output_dir, "gold")

    results = {}
    timings = {}

    print("=" * 60)
    print("NYC 311 + PLUTO PIPELINE")
    print("BRONZE -> SILVER -> GOLD")
    print("=" * 60)

    # --------------------------------------------------
    # 1. Bronze
    # --------------------------------------------------

    if args.full or args.incremental:

        bronze_path = os.path.join(SCRIPT_DIR, "bronze.py")

        if not os.path.isfile(bronze_path):
            print("ERROR: bronze.py does not exist.")
            results["Bronze"] = "failed"

        else:
            try:
                import bronze
                if args.full:
                    bronze_args = ["--full"]
                elif args.incremental:
                    bronze_args = ["--incremental"]
                results["Bronze"], timings["Bronze"] = run_stage("Bronze", bronze, bronze_args)

            except Exception as error:
                print(f"\nERROR: Could not import bronze.py: {error}")
                results["Bronze"] = "failed"

        # Do not continue if Bronze failed
        if results["Bronze"] == "failed":
            results["Silver"] = "skipped"
            results["Gold"] = "skipped"

    else:
        # Use already downloaded Bronze data
        results["Bronze"] = "pre-staged"


    # --------------------------------------------------
    # 2. Silver
    # --------------------------------------------------

    silver_path = os.path.join(SCRIPT_DIR, "silver.py")

    # Check that both scripts exist in the same directory

    if results["Bronze"] == "failed":
        print("\nSilver skipped because Bronze failed.")
        results["Silver"] = "skipped"
    elif not os.path.isfile(silver_path):
        print("\nERROR: silver.py does not exist.")
        results["Silver"] = "failed"
    else:

        try:
            import silver
            silver_args = [
                "--output",
                silver_output_dir,
                "--quarantine-output",
                quarantine_output_dir
            ]
            if args.incremental:
                silver_args.insert(0, "--incremental")
            
            results["Silver"], timings["Silver"] = run_stage("Silver", silver, silver_args)

        except Exception as error:
            print(f"\nERROR: Could not import silver.py: {error}")
            results["Silver"] = "failed"



    # ----------------------------------------------
    # 3. Gold
    # ----------------------------------------------
    gold_path = os.path.join(SCRIPT_DIR, "gold.py")
    
    if results["Silver"] == "failed":
        print("\nGold skipped because Silver failed.")
        results["Gold"] = "skipped"
    elif results["Silver"] == "skipped":
        print("\nGold skipped because Silver skipped.")
        results["Gold"] = "skipped"
    elif not os.path.isfile(gold_path):
        print("\nERROR: gold.py does not exist.")
        results["Gold"] = "failed"
    else:
        try:
            import gold

            results["Gold"], timings["Gold"] = run_stage("Gold", gold, ["--input", gold_input_path, "--output", gold_output_dir])

        except Exception as error:
            print(f"\nERROR: Could not import gold.py: {error}")
            results["Gold"] = "failed"


    # ----------------------------------------------
    # Summary
    # ---------------------------------------------- 
    
    print("\n" + "=" * 60)
    print("PIPELINE SUMMARY")
    print("=" * 60)

    for stage, status in results.items():

        elapsed = (
            f"{timings[stage]:.2f} seconds"
            if stage in timings
            else "not timed"
        )
        print(f"{stage:<10} {status.upper():<10} {elapsed}")

    print("=" * 60)

    # Return failure if an existing stage failed
    if "failed" in results.values():
        print("Pipeline finished with errors.")
        return 1
    else:
        print("Pipeline finished successfully.")
        return 0


# --------------------------------------------------
# Entry point
# -------------------------------------------------- 

if __name__ == "__main__":
    sys.exit(main())
