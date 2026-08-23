"""Bronze ingestion job — reads from a source and lands raw data into a Delta table."""
from __future__ import annotations

import argparse


def _get_dbutils(spark):
    try:
        return dbutils  # type: ignore[name-defined]  # noqa: F821
    except NameError:
        from pyspark.dbutils import DBUtils
        return DBUtils(spark)


def _read_source(spark, dbutils, args: argparse.Namespace):
    source_type = args.source_type
    source_object = args.source_object
    scope = args.secret_scope

    if source_type == "postgres":
        # Credentials are stored in the secret scope under {source_name}_{field}.
        # The source name is derived from the connection name (args.source_name).
        prefix = args.source_name.replace("-", "_")
        jdbc_url = dbutils.secrets.get(scope=scope, key=f"{prefix}_jdbc_url")
        user = dbutils.secrets.get(scope=scope, key=f"{prefix}_user")
        password = dbutils.secrets.get(scope=scope, key=f"{prefix}_password")
        return (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", source_object)
            .option("user", user)
            .option("password", password)
            .option("driver", "org.postgresql.Driver")
            .load()
        )

    if source_type in ("files", "object_storage"):
        # Detect format from file extension; default to parquet.
        ext = source_object.rsplit(".", 1)[-1].lower() if "." in source_object else "parquet"
        fmt = ext if ext in ("parquet", "json", "csv") else "parquet"
        reader = spark.read.format(fmt)
        if fmt == "csv":
            reader = reader.option("header", "true").option("inferSchema", "true")
        return reader.load(source_object)

    if source_type == "kafka":
        bootstrap = dbutils.secrets.get(scope=scope, key="kafka_bootstrap_servers")
        return (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("subscribe", source_object)
            .option("startingOffsets", "earliest")
            .load()
        )

    raise ValueError(f"Unsupported source_type: {source_type!r}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Bronze ingestion")
    parser.add_argument("--dataset-name", required=True)
    parser.add_argument("--catalog", default="platform")
    parser.add_argument("--source-type", required=True)
    parser.add_argument("--source-object", required=True)
    parser.add_argument("--source-name", default="")
    parser.add_argument("--ingestion-mode", default="snapshot",
                        choices=["cdc", "incremental", "streaming", "snapshot"])
    parser.add_argument("--secret-scope", default="medallion")
    parser.add_argument("--watermark-column", default="updated_at")
    args = parser.parse_args()

    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    dbutils = _get_dbutils(spark)

    bronze_table = f"{args.catalog}.bronze.{args.dataset_name}"
    df = _read_source(spark, dbutils, args)

    if args.ingestion_mode == "streaming":
        (
            df.writeStream
            .format("delta")
            .option("checkpointLocation", f"/checkpoints/{args.dataset_name}/bronze")
            .toTable(bronze_table)
            .awaitTermination()
        )
    elif args.ingestion_mode in ("cdc", "incremental"):
        # Append-only write; dedup and merge happen in the silver job.
        df.write.format("delta").mode("append").saveAsTable(bronze_table)
    else:
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(bronze_table)

    records_read = df.count()
    print(f"Bronze write complete: {bronze_table} ({records_read:,} records)")


if __name__ == "__main__":
    main()
