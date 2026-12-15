import csv
import json
import sys
from collections import Counter
from contextlib import closing

import pyarrow as pa
from pyiceberg.expressions import In
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from contracts import ANSWER_COLUMNS, LAB, RUNTIME, SIZE, WORKSPACE, digest, save, validator, ANSWERS

sys.path.insert(0, str(LAB.parent / "lab6"))
sys.path.insert(0, str(WORKSPACE / "lab3/src"))
from common import profile
from storage import open_catalog


SOURCE_RUN = "s3-20261215-a"
ANSWER_SCHEMA = Schema(NestedField(1, "vacancy_id", LongType(), required=True), *(
    NestedField(index, name, StringType(), required=True)
    for index, name in enumerate(ANSWER_COLUMNS[1:], start=2)
))


def connect():
    source = LAB.parent / "lab6" / ".runtime" / SOURCE_RUN
    if not (source / "catalog.sqlite").is_file():
        raise FileNotFoundError("Restore the original lab6 RustFS catalog before running lab7")
    return open_catalog(source, SOURCE_RUN, profile())


def selection(silver, descriptions, size=SIZE):
    ordered = sorted(silver, key=lambda row: (row["published_at"], int(row["vacancy_id"])), reverse=True)
    seen = set()
    selected = []
    for row in ordered:
        text = descriptions[row["source"], row["vacancy_id"]]
        if text in seen:
            continue
        seen.add(text)
        selected.append({"vacancy_id": int(row["vacancy_id"]), "name": row["name"],
                         "description": text, "published_at": row["published_at"].isoformat()})
    if len(selected) < size:
        raise ValueError(f"Only {len(selected)} distinct descriptions found, expected {size}")
    return selected[:size], len(selected)


def prepare(run_id):
    target = RUNTIME / run_id
    target.mkdir(parents=True, exist_ok=False)
    with closing(connect()) as catalog:
        bronze = catalog.load_table("vacancies.bronze")
        silver = catalog.load_table("vacancies.silver")
        rows = silver.scan(selected_fields=("source", "vacancy_id", "name", "published_at")).to_arrow().to_pylist()
        keys = {(row["source"], row["vacancy_id"]) for row in rows}
        if len(keys) != len(rows) or len({int(row["vacancy_id"]) for row in rows}) != len(rows):
            raise ValueError("Duplicate vacancy identity in lab6 Silver")
        descriptions = {}
        scan = bronze.scan(row_filter=In("vacancy_id", {key[1] for key in keys}),
                           selected_fields=("source", "vacancy_id", "description"))
        with scan.to_arrow_batch_reader() as batches:
            for batch in batches:
                for row in batch.to_pylist():
                    key = (row["source"], row["vacancy_id"])
                    if key in keys:
                        if key in descriptions or not row["description"]:
                            raise ValueError(f"Repeated identity or empty description in Bronze: {key}")
                        descriptions[key] = row["description"]
        selected, distinct = selection(rows, descriptions)
        src = {"silver_snapshot": silver.current_snapshot().snapshot_id,
               "bronze_snapshot": bronze.current_snapshot().snapshot_id, "silver_rows": len(rows),
               "selected_rows": len(selected), "distinct_descriptions": distinct,
               "first_date": selected[0]["published_at"], "last_date": selected[-1]["published_at"]}
    with (target / "vacancies.jsonl").open("x", encoding="utf-8", newline="\n") as stream:
        for row in selected:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")
    with (target / "selection.csv").open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["order", "vacancy_id", "published_at", "description_chars", "description_sha256"])
        for order, row in enumerate(selected, start=1):
            text = row["description"]
            writer.writerow([order, row["vacancy_id"], row["published_at"], len(text), digest(text)])
    save(target / "selection.json", src)
    return src


def input_rows(run_id):
    with (RUNTIME / run_id / "vacancies.jsonl").open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream]


def answer_table(catalog, run_id):
    return catalog.create_table_if_not_exists(f"vacancies.lab7_answers_{run_id}", ANSWER_SCHEMA,
                                               location=f"s3://hh-lake/lab7/{run_id}/answers")


def new_answers(rows, seen):
    accepted = {}
    for row in rows:
        key = row["vacancy_id"]
        if key not in seen:
            accepted.setdefault(key, row)
    return list(accepted.values())


def write_batch(table, rows, seen):
    accepted = new_answers(rows, seen)
    if accepted:
        table.append(pa.Table.from_pylist(accepted, schema=table.schema().as_arrow()))
        seen.update(row["vacancy_id"] for row in accepted)
    return len(accepted)


def verify(run_id, target):
    target.mkdir(parents=True, exist_ok=True)
    expected = [row["vacancy_id"] for row in input_rows(run_id)]
    with closing(connect()) as catalog:
        table = catalog.load_table(f"vacancies.lab7_answers_{run_id}")
        rows = table.scan().to_arrow().to_pylist()
        location = table.location()
        snapshot = table.current_snapshot().snapshot_id
    actual = Counter(row["vacancy_id"] for row in rows)
    issue = {"missing_ids": sorted(set(expected) - actual.keys()), "extra_ids": sorted(actual.keys() - set(expected)),
             "duplicate_ids": sorted(key for key, count in actual.items() if count > 1)}
    verdict = {"location": location, "snapshot_id": snapshot, "expected": len(expected), "rows": len(rows),
               "distinct_ids": len(actual), "pass": len(expected) == len(rows) and not any(issue.values()), **issue}
    save(target / "verification.json", verdict)
    if not verdict["pass"]:
        raise ValueError("Missing, duplicate or unexpected rows in Iceberg")
    validate = validator(ANSWERS)
    by_id = {row["vacancy_id"]: row for row in rows}
    with (target / "answers.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=ANSWER_COLUMNS)
        writer.writeheader()
        for key in expected:
            validate.validate(by_id[key])
            writer.writerow(by_id[key])
    return verdict
