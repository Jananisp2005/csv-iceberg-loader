
from pyspark.sql import SparkSession

from loader.config import get_settings


def create_spark_session() -> SparkSession:
    settings = get_settings()

    packages = ",".join([
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0",
        "org.apache.iceberg:iceberg-aws-bundle:1.12.0",
        "org.apache.hadoop:hadoop-aws:3.3.4",
    ])

    builder = (
        SparkSession.builder
        .appName("csv-iceberg-loader")
        .config(
            "spark.jars",
            ",".join([
            "/home/janani/.ivy2/cache/org.apache.iceberg/iceberg-spark-runtime-3.5_2.12/jars/iceberg-spark-runtime-3.5_2.12-1.12.0.jar",
            "/home/janani/iceberg-downloads/iceberg-aws-bundle-1.12.0.jar",
            "/home/janani/.ivy2/cache/org.apache.hadoop/hadoop-aws/jars/hadoop-aws-3.3.4.jar",
            "/home/janani/iceberg-downloads/aws-java-sdk-bundle-1.12.262.jar",
          ]),
        )
        # Iceberg extensions
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )

        # Polaris REST catalog
        .config(
            "spark.sql.catalog.polaris",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config("spark.sql.catalog.polaris.type", "rest")
        .config("spark.sql.catalog.polaris.uri", settings.polaris_uri)
        .config(
            "spark.sql.catalog.polaris.warehouse",
            settings.polaris_warehouse,
        )
        .config(
            "spark.sql.catalog.polaris.credential",
            f"{settings.etl_client_id}:{settings.etl_client_secret}",
        )
        .config(
            "spark.sql.catalog.polaris.scope",
            "PRINCIPAL_ROLE:ALL",
        )
        .config(
            "spark.sql.catalog.polaris.header.X-Iceberg-Access-Delegation",
            "vended-credentials",
        )
        .config("spark.sql.defaultCatalog", "polaris")

        # RustFS raw zone through S3A
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            settings.raw_s3_endpoint,
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            settings.raw_s3_access_key,
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            settings.raw_s3_secret_key,
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true",
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false",
        )
    )

    return builder.getOrCreate()

