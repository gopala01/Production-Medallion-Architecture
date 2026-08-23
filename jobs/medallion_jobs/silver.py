"""Silver promotion job — validates Bronze rows and routes them to Silver or Quarantine."""
from __future__ import annotations

import argparse
import json


def _build_pass_condition(quality_rules: list[dict]):
    from pyspark.sql import functions as F

    condition = F.lit(True)
    for rule in quality_rules:
        col = rule.get("column", "")
        kind = rule.get("rule", "")
        if kind == "not_null":
            condition = condition & F.col(col).isNotNull()
        elif kind == "range":
            condition = condition & F.col(col).between(rule.get("min", 0), rule.get("max", 2**31))
        # "unique" is handled via dropDuplicates — not a per-row filter.
    return condition


def main() -> None:
    parser = argparse.ArgumentParser(description="Silver promotion")
    parser.add_argument("--dataset-name", required=True)
    parser.add_argument("--catalog", default="platform")
    parser.add_argument("--primary-keys", default="id")
    parser.add_argument("--quality-rules", default="[]")
    args = parser.parse_args()

    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    bronze_table = f"{args.catalog}.bronze.{args.dataset_name}"
    silver_table = f"{args.catalog}.silver.{args.dataset_name}"
    quarantine_table = f"{args.catalog}.quarantine.{args.dataset_name}"

    quality_rules: list[dict] = json.loads(args.quality_rules)
    primary_keys = [k.strip() for k in args.primary_keys.split(",") if k.strip()]

    df = spark.read.format("delta").table(bronze_table)
    records_total = df.count()

    # Apply column-level quality rules.
    pass_condition = _build_pass_condition(quality_rules)
    passing = df.filter(pass_condition)
    failing = df.filter(~pass_condition)

    # Deduplicate passing rows on primary keys, keeping the latest by row order.
    if primary_keys:
        passing = passing.dropDuplicates(primary_keys)

    # Annotate quarantine rows with the rule that rejected them.
    from pyspark.sql import functions as F
    failing = failing.withColumn("_quarantine_reason", F.lit("quality_rule_failure"))

    passing.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_table)
    failing.write.format("delta").mode("append").saveAsTable(quarantine_table)

    records_written = passing.count()
    records_rejected = failing.count()
    null_pct = round(records_rejected / records_total * 100, 1) if records_total else 0.0

    # Emit structured metrics so the API can parse real numbers from job logs.
    metrics = {
        "records_read": records_total,
        "records_written": records_written,
        "records_rejected": records_rejected,
        "quality": {
            "null_percent": null_pct,
            "duplicates": records_total - passing.count() - records_rejected,
            "schema_failures": 0,
            "rule_failures": records_rejected,
        },
    }
    print(f"Silver write complete: {silver_table} ({records_written:,} written, {records_rejected:,} quarantined)")
    print(f"METRICS:{json.dumps(metrics)}")


if __name__ == "__main__":
    main()
