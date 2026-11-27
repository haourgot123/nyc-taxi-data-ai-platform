"""SparkSession wired to the Iceberg REST catalog and the S3 warehouse."""

import os

from pyspark.sql import SparkSession

CATALOG = "lakehouse"


def build_spark(app_name: str) -> SparkSession:
    """Create a session whose default catalog is the lakehouse Iceberg catalog.

    Master and driver memory come from spark-submit (see run-job.sh). AWS credentials are
    read by S3FileIO from the standard AWS_* environment variables.
    """
    conf = {
        "spark.sql.extensions": (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        ),
        f"spark.sql.catalog.{CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{CATALOG}.type": "rest",
        f"spark.sql.catalog.{CATALOG}.uri": os.environ.get(
            "ICEBERG_REST_URI", "http://iceberg-rest:8181"
        ),
        f"spark.sql.catalog.{CATALOG}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"spark.sql.catalog.{CATALOG}.client.region": os.environ.get("AWS_REGION", "us-east-1"),
        "spark.sql.defaultCatalog": CATALOG,
        # Bronze timestamps hold NYC wall-clock values tagged as UTC; a UTC session keeps
        # that wall-clock time intact when casting to timestamp_ntz
        "spark.sql.session.timeZone": "UTC",
        # Small data volume: avoid 200 shuffle partitions producing tiny files
        "spark.sql.shuffle.partitions": "8",
        "spark.sql.adaptive.enabled": "true",
    }
    builder = SparkSession.builder.appName(app_name)
    for key, value in conf.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
