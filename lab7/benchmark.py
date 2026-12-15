import argparse
import csv
import time
from pathlib import Path
from statistics import median

from contracts import LAB, RUNTIME, WORK_FORMAT, emit, run_name, save
from iceberg import input_rows
from model import CHUNK_CHARS, OVERLAP_CHARS, LocalModel, chunks


def benchmark(run_id, labels_path, baseline):
    rows = sorted(input_rows(run_id), key=lambda row: -len(row["description"]))[:20]
    with labels_path.open(encoding="utf-8", newline="") as source:
        labels = {int(row["vacancy_id"]): row["work_format"] for row in csv.DictReader(source)}
    if set(labels) != {row["vacancy_id"] for row in rows} or set(labels.values()) - set(WORK_FORMAT):
        raise ValueError("Manual labels must cover exactly the 20 longest selected vacancies")
    model = LocalModel()
    model.work("Аналитик", "Формат работы: удалённо.", "whole", baseline=baseline)
    results = []
    for index, row in enumerate(rows):
        name, description, vacancy_id = row["name"], row["description"], row["vacancy_id"]
        result = {"vacancy_id": vacancy_id, "chars": len(description), "parts": len(list(chunks(description))),
                  "reference": labels[vacancy_id]}
        order = ("whole", "chunks") if index % 2 == 0 else ("chunks", "whole")
        for strategy in order:
            start = time.monotonic()
            label, tokens = model.work(name, description, strategy, baseline=baseline)
            result[strategy] = {"label": label, "seconds": round(time.monotonic() - start, 6), "prompt_tokens": tokens}
        results.append(result)
        emit("benchmark_row", **result)
    accuracy = {strategy: sum(row[strategy]["label"] == row["reference"] for row in results)
                for strategy in ("whole", "chunks")}
    seconds = {strategy: sum(row[strategy]["seconds"] for row in results) for strategy in accuracy}
    per_case = {strategy: median(row[strategy]["seconds"] for row in results) for strategy in accuracy}
    summary = {"model": model.name, "prompt": "baseline" if baseline else "evidence_candidates",
               "cases": len(results), "chunk_chars": CHUNK_CHARS, "overlap_chars": OVERLAP_CHARS,
               "changed": sum(row["whole"]["label"] != row["chunks"]["label"] for row in results),
               "correct": accuracy, "total_seconds": seconds, "median_seconds": per_case,
               "chunk_to_whole_time_ratio": seconds["chunks"] / seconds["whole"],
               "chosen_strategy": "chunks" if accuracy["chunks"] > accuracy["whole"] else "whole",
               "results": results}
    save(RUNTIME / run_id / ("benchmark-baseline.json" if baseline else "benchmark.json"), summary)
    emit("benchmark_finished", **{name: value for name, value in summary.items() if name != "results"})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run_id", type=run_name)
    parser.add_argument("--labels", type=Path, default=LAB / "work-format-labels.csv")
    parser.add_argument("--baseline", action="store_true")
    args = parser.parse_args()
    benchmark(args.run_id, args.labels, args.baseline)
