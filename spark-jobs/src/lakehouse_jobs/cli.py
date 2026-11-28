"""Entry point: `spark-submit main.py <job> [--full-refresh]`."""

import argparse
import logging

from lakehouse_jobs.bronze_to_silver import job as bronze_to_silver
from lakehouse_jobs.common.spark import build_spark
from lakehouse_jobs.maintenance import job as maintenance
from lakehouse_jobs.silver_to_gold import job as silver_to_gold

JOBS = {
    "bronze_to_silver": [bronze_to_silver],
    "silver_to_gold": [silver_to_gold],
    "all": [bronze_to_silver, silver_to_gold],
    # Iceberg compaction + snapshot/orphan cleanup (daily, see orchestration/dags)
    "maintenance": [maintenance],
}


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(prog="lakehouse-jobs")
    parser.add_argument("job", choices=sorted(JOBS))
    parser.add_argument(
        "--full-refresh", action="store_true", help="ignore watermarks and reprocess everything"
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = build_spark(f"lakehouse-{args.job}")
    spark.sparkContext.setLogLevel("WARN")
    try:
        for job in JOBS[args.job]:
            job.run(spark, full_refresh=args.full_refresh)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
