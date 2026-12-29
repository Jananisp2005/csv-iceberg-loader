from loader.spark.session import create_spark_session


def main():
    spark = create_spark_session()

    try:
        # Read CSV from RustFS raw-zone bucket
        path = (
            "s3a://raw-zone/orders/2026-12-24/"
            "orders_2026-12-24.csv"
        )

        raw_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(path)
        )

        print("Raw CSV row count:", raw_df.count())

        # Access Polaris using the same Spark session
        print("\nPolaris namespaces:")
        spark.sql("SHOW NAMESPACES").show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
