import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time
from contextlib import closing

from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from contracts import ANSWERS, BROKER, LAB, RUNTIME, SIZE, VACANCIES, emit, group, now, run_name, save
from model import REGEX_PAUSE
from services import consumer


PAUSE_SECONDS = 120
STOP_AT = 75
POLL_SECONDS = 0.25
SAMPLE_SECONDS = 5


def entries(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_bytes().splitlines(keepends=True) if line.endswith(b"\n")]


def cli_group(run_id, output):
    command = ["docker", "compose", "-f", str(LAB / "compose.yaml"), "-p", f"de-lab7-{run_id}", "exec", "-T",
               "-e", "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
               "--bootstrap-server", "kafka:9092", "--describe", "--group", group(run_id, "decision")]
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", timeout=25, check=True)
    output.write_text(result.stdout + result.stderr, encoding="utf-8")


def spawn(role, run_id, logs, label, backend, strategy):
    path = logs / f"{label}.jsonl"
    with path.open("xb") as out, (logs / f"{label}.stderr.log").open("xb") as err:
        process = subprocess.Popen([sys.executable, "-B", "-X", "utf8", str(LAB / "services.py"), role, run_id,
                                    "--backend", backend, "--strategy", strategy], stdout=out, stderr=err,
                                   stdin=subprocess.DEVNULL, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                                   env={**os.environ, "PYTHONIOENCODING": "utf-8"})
    return process, path


def committed(client, topic):
    tp = TopicPartition(topic, 0)
    low, high = client.get_watermark_offsets(tp, timeout=5, cached=False)
    next_offset = client.committed([tp], timeout=5)[0].offset
    return high, low if next_offset < 0 else next_offset


def run(run_id, backend):
    runtime = RUNTIME / run_id
    logs = runtime / "logs"
    logs.mkdir(exist_ok=False)
    if backend == "llm":
        strategy = json.loads((runtime / "benchmark.json").read_text(encoding="utf-8"))["chosen_strategy"]
    else:
        strategy = "whole"
    admin = AdminClient({"bootstrap.servers": BROKER})
    topics = admin.create_topics([NewTopic(name, 1, 1) for name in (VACANCIES, ANSWERS)], request_timeout=15)
    for future in topics.values():
        future.result(timeout=20)
    samples, outcomes, processes = [], {}, []
    phase = "running"
    pause_started = None
    paused_seconds = 0.0
    decision_restarted = False

    try:
        prod, prod_log = spawn("producer", run_id, logs, "producer", backend, strategy)
        processes.append(prod)
        if prod.wait(timeout=120) or len(entries(prod_log)) != SIZE:
            raise RuntimeError("Producer did not publish exactly 150 confirmed messages")
        store, sink_log = spawn("sink", run_id, logs, "sink", backend, strategy)
        processes.append(store)
        with closing(consumer(run_id, "decision")) as observer:
            origin = time.monotonic()
            head, point = committed(observer, VACANCIES)
            if (head, point) != (SIZE, 0):
                raise RuntimeError(f"Unexpected starting watermarks: {head=}, {point=}")
            worker, decision_log = spawn("decision", run_id, logs, "decision-before", backend, strategy)
            processes.append(worker)
            emit("stream_started", run_id=run_id, backend=backend, strategy=strategy, sent=head)
            deadline, next_sample = origin + 3600, origin
            cached_head, observed = head, point
            while time.monotonic() < deadline:
                log = entries(decision_log)
                acknowledgements = [entry for entry in log if entry["event"] == "decision_committed"]
                written = next((entry["total_written"] for entry in reversed(entries(sink_log))
                                if entry["event"] == "sink_committed"), 0)
                if store.poll() not in (None, 0):
                    raise RuntimeError("Iceberg sink exited before completing")
                if phase != "paused" and worker.poll() is not None:
                    raise RuntimeError("Decision Service exited before its scheduled interruption")
                if not decision_restarted and phase == "running" and acknowledgements and acknowledgements[-1]["next_offset"] >= STOP_AT:
                    worker.kill()
                    worker.wait(timeout=10)
                    pause_started = time.monotonic()
                    cached_head, stopped_offset = committed(observer, VACANCIES)
                    if not 70 <= stopped_offset <= 80:
                        raise RuntimeError(f"Decision Service was stopped outside the expected window: {stopped_offset}")
                    outcomes.update(stopped_pid=worker.pid, stopped_at=now(), stopped_offset=stopped_offset,
                                    stop_exit_code=worker.returncode)
                    phase, next_sample = "paused", 0
                    emit("forced_stop", offset=stopped_offset, lag=cached_head-stopped_offset)
                    cli_group(run_id, logs / "group-paused.txt")
                if phase == "paused" and time.monotonic() - pause_started >= PAUSE_SECONDS:
                    _, point = committed(observer, VACANCIES)
                    if point != outcomes["stopped_offset"]:
                        raise RuntimeError("Committed vacancy offset moved during the interruption")
                    paused_seconds = time.monotonic() - pause_started
                    worker, decision_log = spawn("decision", run_id, logs, "decision-after", backend, strategy)
                    processes.append(worker)
                    outcomes.update(restarted_pid=worker.pid, restarted_at=now(), pause_s=round(paused_seconds, 3),
                                    offset_before_restart=point)
                    phase, next_sample, decision_restarted = "resumed", 0, True
                    emit("restarted", offset=point)
                if decision_restarted and "first_offset_after_restart" not in outcomes:
                    received = next((entry for entry in entries(decision_log) if entry["event"] == "vacancy_received"), None)
                    if received:
                        if received["offset"] != outcomes["stopped_offset"]:
                            raise RuntimeError("First delivery did not resume at the saved offset")
                        outcomes.update(first_offset_after_restart=received["offset"], first_id_after_restart=received["vacancy_id"])
                finishing = decision_restarted and store.poll() == 0 and written == SIZE
                if time.monotonic() >= next_sample or finishing:
                    cached_head, observed = committed(observer, VACANCIES)
                    elapsed = time.monotonic() - origin
                    samples.append({"elapsed_s": round(elapsed, 3), "at": now(), "phase": phase,
                                    "end_offset": cached_head, "decision_offset": observed, "kafka_lag": cached_head-observed,
                                    "iceberg_rows": written, "end_to_end_lag": SIZE-written})
                    next_sample = time.monotonic() + SAMPLE_SECONDS
                    if len(samples) % 6 == 1:
                        emit("progress", **samples[-1])
                if finishing and observed == SIZE:
                    break
                time.sleep(POLL_SECONDS)
            else:
                raise TimeoutError("Pipeline exceeded the one-hour experiment deadline")
            if "first_offset_after_restart" not in outcomes:
                raise RuntimeError("Resume evidence is missing")
            cli_group(run_id, logs / "group-final.txt")
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=15)
        if samples:
            with (runtime / "metrics.csv").open("w", encoding="utf-8", newline="") as out:
                writer = csv.DictWriter(out, fieldnames=samples[0].keys())
                writer.writeheader()
                writer.writerows(samples)
        save(runtime / "restart.json", outcomes)

    from iceberg import verify

    checks = verify(run_id, runtime)
    elapsed = samples[-1]["elapsed_s"]
    metrics = {"backend": backend, "strategy": strategy, "sent": SIZE, "iceberg_rows": checks["rows"],
               "elapsed_s": elapsed, "active_s": round(elapsed-paused_seconds, 3),
               "vacancies_per_min_active": round(SIZE * 60 / (elapsed-paused_seconds), 3),
               "vacancies_per_min_with_pause": round(SIZE * 60 / elapsed, 3),
               "max_kafka_lag": max(sample["kafka_lag"] for sample in samples),
               "final_kafka_lag": samples[-1]["kafka_lag"], "final_end_to_end_lag": samples[-1]["end_to_end_lag"],
               "sample_interval_s": SAMPLE_SECONDS, "sample_count": len(samples)}
    if backend == "regex":
        metrics["regex_delay_s"] = REGEX_PAUSE
    save(runtime / "summary.json", metrics)
    target = LAB / "evidence" / run_id
    target.mkdir(parents=True, exist_ok=False)
    for name in ("selection.csv", "selection.json", "metrics.csv", "restart.json", "summary.json", "verification.json"):
        shutil.copyfile(runtime / name, target / name)
    for name in ("producer.jsonl", "decision-before.jsonl", "decision-after.jsonl", "sink.jsonl", "group-paused.txt", "group-final.txt"):
        shutil.copyfile(logs / name, target / name)
    if backend == "llm":
        shutil.copyfile(runtime / "benchmark.json", target / "benchmark.json")
        if (runtime / "benchmark-baseline.json").exists():
            shutil.copyfile(runtime / "benchmark-baseline.json", target / "benchmark-baseline.json")
        for name in ("model-source.json", "model-health.json", "llama-release.json"):
            asset = RUNTIME / name
            if asset.exists():
                save(target / name, json.loads(asset.read_text(encoding="utf-8-sig")))
    shutil.copyfile(runtime / "answers.csv", target / "answers.csv")
    emit("stream_verified", **metrics)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("prepare", "run"))
    parser.add_argument("run_id", type=run_name)
    parser.add_argument("--backend", choices=("llm", "regex"), default="llm")
    args = parser.parse_args()
    if args.command == "prepare":
        from iceberg import prepare

        emit("selection_ready", **prepare(args.run_id))
    else:
        run(args.run_id, args.backend)
