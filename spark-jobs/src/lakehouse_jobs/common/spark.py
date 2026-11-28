"""SparkSession wired to the Lakekeeper Iceberg REST catalog and the S3 warehouse."""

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
            "ICEBERG_REST_URI", "http://lakekeeper:8181/catalog"
        ),
        # Lakekeeper serves several warehouses; this one maps to the S3 bucket prefix
        f"spark.sql.catalog.{CATALOG}.warehouse": os.environ.get(
            "LAKEHOUSE_WAREHOUSE", "lakehouse"
        ),
        # Use our own S3 credentials (AWS_* env) instead of catalog-provided access
        f"spark.sql.catalog.{CATALOG}.header.X-Iceberg-Access-Delegation": "client-managed",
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
