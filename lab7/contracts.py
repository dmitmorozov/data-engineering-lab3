import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


LAB = Path(__file__).resolve().parent
RUNTIME = LAB / ".runtime"
WORKSPACE = LAB.parents[2]
BROKER = "127.0.0.1:19092"
VACANCIES = "vacancies"
ANSWERS = "answers"
GRADE = ("junior", "middle", "senior", "lead")
WORK_FORMAT = ("офис", "гибрид", "удалённо", "не указано")
ANSWER_COLUMNS = ("vacancy_id", "grade", "work_format", "model", "answered_at")
SIZE = 150


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def emit(event, **details):
    print(json.dumps({"event": event, "at": now(), **details}, ensure_ascii=False), flush=True)


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def run_name(value):
    if not re.fullmatch(r"[a-z][a-z0-9_]{2,31}", value):
        raise ValueError("run ID must be 3–32 lower-case letters, digits or underscores")
    return value


def group(run_id, role):
    return f"lab7-{run_id}-{role}"


def validator(topic):
    schema = json.loads((LAB / "schemas" / f"{topic}.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    checker = FormatChecker()

    @checker.checks("date-time", raises=ValueError)
    def utc_timestamp(text):
        return isinstance(text, str) and text.endswith("Z") and "T" in text and datetime.fromisoformat(text) is not None

    return Draft202012Validator(schema, format_checker=checker)
