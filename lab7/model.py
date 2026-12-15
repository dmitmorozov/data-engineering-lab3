import json
import re
import time

import requests

from contracts import GRADE, WORK_FORMAT


MODEL_NAME = "Qwen2.5-0.5B-Instruct-Q4_K_M"
REGEX_NAME = "regex-ru-v1"
MODEL_API = "http://127.0.0.1:18087"
REGEX_PAUSE = 1.5
CHUNK_CHARS = 1200
OVERLAP_CHARS = 200
FORMAT_ORDER = ("гибрид", "удалённо", "офис", "не указано")
FORMAT_SIGNALS = {
    "гибрид": r"\b(?:гибрид\w*|hybrid)\b(?!\s+\w*(?:архитектур|облак|модел)\w*)",
    "удалённо": (r"\b(?:удал[её]нн\w*\s+(?:работ\w*|формат\w*|график\w*|обучени\w*)|"
                 r"(?:формат|график)\s+(?:работы\s*[:—–-]?\s*)?[:—–-]?\s*удал[её]нн\w*|"
                 r"удал[её]нно|удал[её]нк\w*|remote|работ\w*\s+из\s+дом[ау])\b"),
    "офис": (r"\b(?:офисн\w*\s+формат|(?:работ\w*|стажировк\w*)\s+(?:только\s+)?в\s+офис\w*|"
             r"формат\s+(?:работы\s*)?[:—–-]?\s*офис|office[- ]based)\b"),
}


def chunks(text):
    start = 0
    while start < len(text):
        end = min(start + CHUNK_CHARS, len(text))
        if end < len(text):
            space = text.rfind(" ", end - OVERLAP_CHARS, end)
            if space >= 0:
                end = space
        yield text[start:end]
        if end == len(text):
            break
        start = end - OVERLAP_CHARS


def combined_format(values):
    values = set(values)
    return next(label for label in FORMAT_ORDER if label in values)


def format_candidates(name, text):
    title = name.lower()
    description = text.lower()
    available = [label for label, pattern in FORMAT_SIGNALS.items() if re.search(pattern, description)]
    if re.search(r"\bв\s+офис(е)?\s*$", title) and "офис" not in available:
        available.append("офис")
    return tuple(available) or ("не указано",)


class LocalModel:
    name = MODEL_NAME

    def __init__(self):
        self.session = requests.Session()

    def infer(self, name, text, question, choices, *, cache=False, query_last=False):
        task = f"{question}\nВарианты: {', '.join(choices)}.\n"
        vacancy = f"Название: {name}\nТекст вакансии:\n{text}\n"
        message = vacancy + task if query_last else task + vacancy
        prompt = ("<|im_start|>system\nТы классифицируешь русские вакансии. Отвечай строго по схеме JSON."
                  f"<|im_end|>\n<|im_start|>user\n{message}<|im_end|>\n<|im_start|>assistant\n")
        schema = {"type": "object", "properties": {"answer": {"enum": list(choices)}},
                  "required": ["answer"], "additionalProperties": False}
        payload = {"prompt": prompt, "json_schema": schema, "temperature": 0, "n_predict": 64,
                   "seed": 7, "cache_prompt": cache, "stop": ["<|im_end|>"]}
        for attempt in range(3):
            try:
                response = self.session.post(f"{MODEL_API}/completion", json=payload, timeout=(5, 120))
                response.raise_for_status()
                result = response.json()
                answer = json.loads(result["content"])["answer"]
                if answer not in choices or result.get("truncated"):
                    raise ValueError("Local model emitted an invalid answer or truncated its context")
                return answer, result["tokens_evaluated"]
            except (requests.RequestException, ValueError, KeyError):
                if attempt == 2:
                    raise
                time.sleep(0.5 * (attempt + 1))

    def work(self, name, text, strategy, *, baseline=False, cache=False):
        question = ("Какой режим работы явно предлагается? Сочетание офиса и удалённой работы означает гибрид. "
                    "Адрес компании сам по себе не означает офис. Если режим явно не упомянут, выбери не указано.")
        content = [text] if strategy == "whole" else list(chunks(text))
        guesses = [self.infer(name, part, question, WORK_FORMAT if baseline else format_candidates(name, part),
                              cache=cache, query_last=not baseline) for part in content]
        return combined_format(answer for answer, _ in guesses), [count for _, count in guesses]

    def classify(self, vacancy, strategy):
        grade, _ = self.infer(vacancy["name"], vacancy["description"],
                              "Какой грейд предполагают название, требования и ответственность? Выбери самый вероятный.",
                              GRADE, cache=True, query_last=True)
        work, _ = self.work(vacancy["name"], vacancy["description"], strategy, cache=True)
        return grade, work


class RegexModel:
    name = REGEX_NAME
    grades = (
        ("lead", r"\b(?:lead|team[ -]?lead|тимлид\w*|руководител\w*|лидирующ\w*)\b"),
        ("senior", r"\b(?:senior|сеньор\w*|старш\w*|ведущ\w*)\b"),
        ("middle", r"\b(?:middle|мидл\w*|средн\w*\s+уров\w*)\b"),
        ("junior", r"\b(?:junior|джун\w*|младш\w*|начинающ\w*|стаж[её]р\w*)\b"),
    )

    def classify(self, vacancy, strategy):
        time.sleep(REGEX_PAUSE)
        title, description = (vacancy[field].lower() for field in ("name", "description"))
        grade = next((grade for text in (title, description) for grade, pattern in self.grades
                      if re.search(pattern, text)), "unknown")
        hybrid = re.search(r"\b(?:гибрид\w*|hybrid)\b", description)
        remote = re.search(r"\b(?:удал[её]н\w*|дистанцион\w*|remote)\b", description)
        office = re.search(r"\b(?:работ\w*\s+в\s+офис\w*|офисн\w*\s+формат|office[- ]based)\b", description)
        work = "гибрид" if hybrid or (remote and office) else "удалённо" if remote else "офис" if office else "не указано"
        return grade, work
