import argparse
import csv
import hashlib
import json
import os
import re
import sys
from contextlib import closing
from datetime import date
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path
from pyspark.sql import SparkSession

from pipeline import BRONZE_COLUMNS, SILVER_COLUMNS, clean, gold_version, quality, stack_metrics
from storage import GOLD_SCHEMA, SILVER_PARTITION, SILVER_SCHEMA, append_csv, bronze_schema, open_catalog
from verification import compare_hw3, original_vacancies, snapshot_diff, write_rankings


HERE = Path(__file__).resolve().parent
BRONZE = "vacancies.bronze"
SILVER = "vacancies.silver"
GOLD = "vacancies.gold"
GOLD_TAG = "hw3"
QUALITY_FIELDS = ("source", "vacancy_id", "name", "published_at", "snapshot_date", "area", "experience",
                  "key_skills", "salary_from", "salary_to", "currency", "gross")


def file_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load_rates(spark, path):
    pairs = {}
    with path.open(encoding="utf-8", newline="") as source:
        for row in csv.DictReader(source):
            publication = date.fromisoformat(row["publication_date"])
            effective = date.fromisoformat(row["effective_date"])
            key = (publication, row["currency"])
            rate = (Decimal(row["rub"]) / int(row["nominal"])).quantize(Decimal("0.00000001"))
            if effective > publication or rate <= 0 or key in pairs:
                raise ValueError(f"Invalid or duplicate historical exchange rate: {key}")
            pairs[key] = rate
    return spark.createDataFrame([(day, code, rate) for (day, code), rate in pairs.items()],
                                 "published_at date, currency string, rub_per_unit decimal(16,8)")


def snapshot_report(table):
    old_id = table.refs()[GOLD_TAG].snapshot_id
    current_id = table.current_snapshot().snapshot_id
    if old_id == current_id:
        raise ValueError("The hw3 tag must identify the earlier Gold snapshot")
    history = table.inspect.history().to_pylist()
    snapshots = table.inspect.snapshots().to_pylist()
    old = table.scan().use_ref(GOLD_TAG).to_arrow().to_pylist()
    new = table.scan(snapshot_id=current_id).to_arrow().to_pylist()
    return old, new, {
        "table_location": table.location(), "tag": GOLD_TAG, "tag_snapshot_id": old_id,
        "current_snapshot_id": current_id,
        "history": [{**row, "made_current_at": row["made_current_at"].isoformat()} for row in history],
        "snapshots": [{**row, "committed_at": row["committed_at"].isoformat()} for row in snapshots],
        "version_comparison": snapshot_diff(old, new),
    }


def run_pipeline(args, catalog, evidence, spark):
    from common import dataset, save_json

    manifest = dataset()
    jsonl = args.workspace / "lab3/generated/vacancies.jsonl"
    if file_sha256(jsonl) != manifest["jsonl_sha256"]:
        raise ValueError("Lab 3 JSONL does not match its dataset manifest")
    identities = {("hh", str(row["vacancy_id"])) for row in original_vacancies(jsonl)}
    if len(identities) != manifest["file_count"]:
        raise ValueError("Lab 3 JSONL contains an unexpected number of distinct vacancy IDs")

    csv_path = args.workspace / "data/it_vacancies_2024.csv"
    with csv_path.open(encoding="utf-8-sig", newline="") as source:
        if tuple(next(csv.reader(source))) != BRONZE_COLUMNS:
            raise ValueError("Unexpected source CSV header")
    bronze = catalog.create_table(BRONZE, bronze_schema(BRONZE_COLUMNS))
    rows_written = append_csv(bronze, csv_path)
    if rows_written != bronze.scan().count():
        raise ValueError("Bronze read-back count differs from its input")
    save_json(evidence / "bronze.json", {
        "rows": rows_written, "location": bronze.location(), "format": "parquet",
        "columns": {field.name: str(field.field_type) for field in bronze.schema().fields},
        "csv_sha256": file_sha256(csv_path),
    })
    print(f"Bronze: {rows_written} vacancies", flush=True)

    bronze_projection = spark.createDataFrame(bronze.scan(selected_fields=QUALITY_FIELDS).to_arrow())
    ids = spark.createDataFrame(sorted(identities), "source string, vacancy_id string")
    rates = load_rates(spark, HERE / "fx_rates.csv")
    checks_frame, checks = clean(bronze_projection, ids, rates, args.as_of)
    checks_frame = checks_frame.cache()
    try:
        dq = quality(checks_frame, checks)
        dq["as_of"] = args.as_of.isoformat()
        save_json(evidence / "quality.json", dq)
        if dq["vacancies"] != len(identities) or any(dq[key] for key in (
            "required_fields", "duplicate_identity", "publication_date", "salary_currency_or_gross",
        )):
            raise ValueError("Required Silver quality checks failed. See quality.json")
        silver_data = checks_frame.select(*SILVER_COLUMNS).toArrow()
    finally:
        checks_frame.unpersist()
    silver = catalog.create_table(SILVER, SILVER_SCHEMA, partition_spec=SILVER_PARTITION)
    silver.append(silver_data.cast(silver.schema().as_arrow()))
    rows_written = silver.scan().count()
    if rows_written != len(identities):
        raise ValueError("Silver read-back count differs from the segment size")
    partitions = silver.inspect.partitions().to_pylist()
    save_json(evidence / "silver.json", {
        "rows": rows_written, "location": silver.location(), "partition_spec": str(silver.spec()),
        "partitions": [{"month": f"{1970 + p['partition']['published_month'] // 12:04d}-"
                                   f"{1 + p['partition']['published_month'] % 12:02d}",
                        "rows": p["record_count"], "files": p["file_count"]} for p in partitions],
    })
    print(f"Silver: {rows_written} analysts", flush=True)

    rows = spark.createDataFrame(silver.scan().to_arrow())
    metrics = stack_metrics(rows).cache()
    try:
        gold = catalog.create_table(GOLD, GOLD_SCHEMA)
        baseline = gold_version(metrics, 30).toArrow().cast(gold.schema().as_arrow())
        gold.append(baseline, snapshot_properties={"min-salary-n": "30"})
        old = gold.scan().to_arrow().to_pylist()
        legacy = stack_metrics(rows, legacy=True).where("salary_n > 0").toArrow().to_pylist()
        lab3 = compare_hw3(
            old, legacy, jsonl,
            args.workspace / "lab3/artifacts/validation-20261101/results/mrall/counts.csv",
            args.workspace / "lab3/artifacts/analysis-20261101/results/salary_effects_full.csv", evidence,
        )
        gold.manage_snapshots().create_tag(gold.current_snapshot().snapshot_id, GOLD_TAG).commit()
        next_version = gold_version(metrics, 10).toArrow().cast(gold.schema().as_arrow())
        gold.overwrite(next_version, snapshot_properties={"min-salary-n": "10"})
    finally:
        metrics.unpersist()
    old, new, summary = snapshot_report(catalog.load_table(GOLD))
    save_json(evidence / "snapshots.json", summary)
    write_rankings(evidence / "rankings.csv", old, new, lab3)
    print(f"Gold: {len(new)} stacks, tag {GOLD_TAG}", flush=True)


def inspect_run(catalog, session, evidence):
    from common import save_json, s3_client

    old, new, result = snapshot_report(catalog.load_table(GOLD))
    result.update({"hw3_rows": len(old), "current_rows": len(new),
                   "tables": {name: catalog.load_table(name).location() for name in (BRONZE, SILVER, GOLD)}})
    if session.storage == "s3":
        prefix = f"lab6/{session.run_id}/"
        pages = s3_client().get_paginator("list_objects_v2").paginate(Bucket="hh-lake", Prefix=prefix)
        objects = [{"key": obj["Key"], "bytes": obj["Size"]}
                   for page in pages for obj in page.get("Contents", [])]
        if not objects:
            raise ValueError(f"No objects exist below the run prefix {prefix}")
        save_json(evidence / "s3-objects.json", {"bucket": "hh-lake", "prefix": prefix, "objects": objects})
    save_json(evidence / "fresh-read.json", result)
    print(f"Read {len(old)} tagged and {len(new)} current Gold rows in a new session", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Run or inspect the analyst medallion pipeline")
    parser.add_argument("command", choices=("run", "inspect"))
    parser.add_argument("--storage", choices=("local", "s3"), default="local")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--as-of", type=date.fromisoformat, default=date.today())
    workspace = next((parent for parent in HERE.parents if (parent / "lab3/generated/vacancies.jsonl").is_file()),
                     HERE.parent)
    parser.add_argument("--workspace", type=Path, default=workspace)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,47}", args.run_id):
        parser.error("--run-id must contain 1–48 lowercase letters, digits or hyphens")
    args.workspace = args.workspace.resolve()
    sys.path.insert(0, str(args.workspace / "lab3/src"))
    from common import profile, save_json, s3_client, utc_now

    runtime = HERE / ".runtime"
    run_dir = runtime / args.run_id
    evidence = run_dir / "evidence"
    if args.command == "inspect" and not (run_dir / "catalog.sqlite").is_file():
        parser.error("No existing catalog was found for this run ID")
    if args.command == "inspect":
        environment = json.loads((evidence / "environment.json").read_text(encoding="utf-8"))
        if environment["storage"] != args.storage:
            parser.error("The storage mode must match the original run")
    connection = profile() if args.storage == "s3" else None
    if args.command == "run":
        if args.storage == "s3":
            existing = s3_client().list_objects_v2(Bucket="hh-lake", Prefix=f"lab6/{args.run_id}/", MaxKeys=1)
            if existing["KeyCount"]:
                parser.error("The RustFS prefix already exists. Choose a new run ID")
        run_dir.mkdir(parents=True, exist_ok=False)
        save_json(evidence / "environment.json", {
            "run_id": args.run_id, "storage": args.storage, "started_at": utc_now(),
            "python": sys.version.split()[0], "spark": version("pyspark"),
            "iceberg": version("pyiceberg"), "arrow": version("pyarrow"),
        })
    with closing(open_catalog(run_dir, args.run_id, connection)) as catalog:
        if args.command == "inspect":
            inspect_run(catalog, args, evidence)
            return
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        spark = (SparkSession.builder.appName("lab6-vacancies").master("local[2]")
                 .config("spark.ui.enabled", "false").config("spark.driver.memory", "768m")
                 .config("spark.driver.host", "127.0.0.1").config("spark.sql.shuffle.partitions", "8")
                 .config("spark.sql.execution.arrow.maxRecordsPerBatch", "2048")
                 .config("spark.local.dir", str(run_dir / "spark")).getOrCreate())
        try:
            spark.sparkContext.setLogLevel("WARN")
            run_pipeline(args, catalog, evidence, spark)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
