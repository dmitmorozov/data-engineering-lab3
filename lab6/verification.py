import csv
import json
from collections import Counter, defaultdict
from statistics import median


def original_vacancies(source):
    with source.open(encoding="utf-8") as lines:
        for line in lines:
            record = json.loads(line)
            if record["source_segment"] != "analysts":
                raise ValueError("The input manifest contains a segment other than analysts")
            yield record["vacancy"]


def compare_hw3(gold, legacy, input_path, reference_path, salary_effects, destination):
    from analyze import combinations, parse_salary
    from common import save_json
    from results import read_counts

    original = read_counts(reference_path)
    gold_counts = {tuple(row["skills"]): row["vacancies_n"] for row in gold}
    count_diff = [
        {"skills": key, "lab3": original.get(key), "lab6": gold_counts.get(key)}
        for key in sorted(original.keys() | gold_counts.keys()) if original.get(key) != gold_counts.get(key)
    ]
    paid = defaultdict(list)
    for vacancy in original_vacancies(input_path):
        salary = parse_salary(vacancy["salary"])
        if salary and salary["currency"] == "RUR" and not salary["gross"]:
            names = sorted({skill.strip() for skill in vacancy["key_skills"] if skill.strip()})
            for key in combinations(names):
                paid[key].append(salary["value"])
    legacy_reference = {key: (len(values), median(values)) for key, values in paid.items()}
    legacy_spark = {tuple(row["skills"]): (row["salary_n"], row["median"]) for row in legacy if row["salary_n"]}
    salary_diff = [
        {"skills": key, "lab3": legacy_reference.get(key), "spark": legacy_spark.get(key)}
        for key in sorted(legacy_reference.keys() | legacy_spark.keys())
        if legacy_reference.get(key) != legacy_spark.get(key)
    ]
    with salary_effects.open(encoding="utf-8", newline="") as source:
        saved = {tuple(json.loads(row["skills_json"])): (int(row["salary_n"]), float(row["median_rur"]))
                 for row in csv.DictReader(source) if row["tax_group"] == "net"}
    rebuilt = {key: value for key, value in legacy_reference.items() if len(key) in (2, 3)}
    differences = {
        "frequency_diff": count_diff,
        "legacy_salary_diff": salary_diff,
        "saved_lab3_diff_keys": sorted(key for key in saved.keys() | rebuilt.keys()
                                       if saved.get(key) != rebuilt.get(key)),
    }
    summary = {"frequency_keys": len(original), "legacy_salary_keys": len(legacy_reference),
               "saved_lab3_salary_keys": len(saved),
               "full_match": not any(differences.values()), **differences}
    save_json(destination / "lab3-verification.json", summary)
    if not summary["full_match"]:
        raise ValueError("Lab 3 verification failed. See lab3-verification.json")
    return legacy_reference


def snapshot_diff(old, new):
    previous = {tuple(row["skills"]): row for row in old}
    current = {tuple(row["skills"]): row for row in new}
    if previous.keys() != current.keys():
        raise ValueError("Gold keys changed when the salary threshold changed")
    bands = Counter()
    for key, before in previous.items():
        after = current[key]
        paid = before["salary_n"]
        if before["vacancies_n"] != after["vacancies_n"] or paid != after["salary_n"]:
            raise ValueError(f"Stack support changed for {key}")
        old_median, new_median = before["median_net_rub"], after["median_net_rub"]
        if (old_median is not None) != (paid >= 30) or (new_median is not None) != (paid >= 10):
            raise ValueError(f"Median violates the threshold for {key}")
        if paid >= 30 and old_median != new_median:
            raise ValueError(f"Median changed despite unchanged inputs for {key}")
        band = "below_10" if paid < 10 else "new_at_10" if paid < 30 else "already_at_30"
        bands[len(key), band] += 1
    return [{"kind": kind, **{band: bands[kind, band] for band in ("below_10", "new_at_10", "already_at_30")}}
            for kind in range(1, 4)]


def write_rankings(path, old, new, legacy):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["version", "ranking", "kind", "rank", "skills_json", "vacancies_n", "salary_n",
                         "median_net_rub", "lab3_net_salary_n", "lab3_net_median_rub"])
        for version, rows in (("hw3", old), ("threshold10", new)):
            for kind in range(1, 4):
                group = [row for row in rows if row["kind"] == kind]
                frequency = sorted(group, key=lambda row: (-row["vacancies_n"], row["skills"]))[:10]
                available = [row for row in group if row["median_net_rub"] is not None]
                by_salary = sorted(available, key=lambda row: (-row["median_net_rub"], row["skills"]))[:10]
                for ranking, top in (("frequency", frequency), ("median_net_rub", by_salary)):
                    for rank, row in enumerate(top, start=1):
                        key = tuple(row["skills"])
                        previous_n, previous_median = legacy.get(key, (0, None))
                        writer.writerow([version, ranking, kind, rank, json.dumps(key, ensure_ascii=False),
                                         row["vacancies_n"], row["salary_n"], row["median_net_rub"],
                                         previous_n, previous_median])
