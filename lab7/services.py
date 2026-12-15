import argparse
import json
import time
from contextlib import closing

from confluent_kafka import Consumer, KafkaException, Producer

from contracts import ANSWERS, BROKER, SIZE, VACANCIES, emit, group, now, run_name, validator


def publisher():
    return Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, "acks": "all",
                     "delivery.timeout.ms": 30_000})


def consumer(run_id, role):
    return Consumer({"bootstrap.servers": BROKER, "group.id": group(run_id, role),
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "enable.auto.offset.store": False, "max.poll.interval.ms": 900_000})


def publish(client, topic, row):
    result = []
    client.produce(topic, key=str(row["vacancy_id"]), value=json.dumps(row, ensure_ascii=False).encode("utf-8"),
                   on_delivery=lambda error, message: result.append((error, message)))
    outstanding = client.flush(31)
    if outstanding or len(result) != 1:
        raise TimeoutError(f"Delivery confirmation missing for {topic}")
    error, message = result[0]
    if error:
        raise KafkaException(error)
    return message.offset()


def receive(client, validate, timeout):
    message = client.poll(timeout)
    if message is None:
        return None, None
    if message.error():
        raise KafkaException(message.error())
    row = json.loads(message.value())
    validate.validate(row)
    if message.key() != str(row["vacancy_id"]).encode("utf-8"):
        raise ValueError("Kafka key differs from vacancy_id")
    return message, row


def commit(client, message):
    offsets = client.commit(message=message, asynchronous=False)
    if any(partition.error for partition in offsets):
        raise KafkaException(next(partition.error for partition in offsets if partition.error))
    return offsets[0].offset


def producer(run_id):
    from iceberg import input_rows

    client = publisher()
    validate = validator(VACANCIES)
    for item in input_rows(run_id):
        row = {key: item[key] for key in ("vacancy_id", "name", "description")}
        row["sent_at"] = now()
        validate.validate(row)
        offset = publish(client, VACANCIES, row)
        emit("vacancy_sent", vacancy_id=item["vacancy_id"], offset=offset, sent_at=row["sent_at"])


def decision(run_id, backend, strategy):
    from model import LocalModel, RegexModel

    model = LocalModel() if backend == "llm" else RegexModel()
    output = publisher()
    input_schema, output_schema = validator(VACANCIES), validator(ANSWERS)
    with closing(consumer(run_id, "decision")) as source:
        source.subscribe([VACANCIES])
        while True:
            message, vacancy = receive(source, input_schema, 1.0)
            if message is None:
                continue
            vacancy_id = vacancy["vacancy_id"]
            emit("vacancy_received", vacancy_id=vacancy_id, offset=message.offset())
            started = time.monotonic()
            grade, work_format = model.classify(vacancy, strategy)
            answer = {"vacancy_id": vacancy_id, "grade": grade, "work_format": work_format,
                      "model": model.name, "answered_at": now()}
            output_schema.validate(answer)
            answer_offset = publish(output, ANSWERS, answer)
            next_offset = commit(source, message)
            emit("decision_committed", vacancy_id=vacancy_id, offset=message.offset(), next_offset=next_offset,
                 answer_offset=answer_offset, elapsed_s=round(time.monotonic() - started, 6))


def sink(run_id):
    from iceberg import answer_table, connect, write_batch

    validate = validator(ANSWERS)
    with closing(connect()) as catalog, closing(consumer(run_id, "sink")) as source:
        table = answer_table(catalog, run_id)
        seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
        source.subscribe([ANSWERS])
        emit("sink_ready", total_written=len(seen), table=table.location())
        rows = []
        while len(seen) < SIZE:
            message, row = receive(source, validate, 0.5)
            if message is not None:
                if not rows:
                    deadline = time.monotonic() + 2.0
                rows.append(row)
                last_message = message
            if rows and (len(rows) >= 5 or time.monotonic() >= deadline):
                written = write_batch(table, rows, seen)
                next_offset = commit(source, last_message)
                emit("sink_committed", new=written, replay=len(rows) - written, total_written=len(seen),
                     next_offset=next_offset)
                rows.clear()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("producer", "decision", "sink"))
    parser.add_argument("run_id", type=run_name)
    parser.add_argument("--backend", choices=("llm", "regex"), default="llm")
    parser.add_argument("--strategy", choices=("whole", "chunks"), default="whole")
    args = parser.parse_args()
    if args.role == "producer":
        producer(args.run_id)
    elif args.role == "decision":
        decision(args.run_id, args.backend, args.strategy)
    else:
        sink(args.run_id)


if __name__ == "__main__":
    main()
