from decimal import Decimal

from pyspark.sql import Window, functions as F


BRONZE_COLUMNS = (
    "source", "vacancy_id", "status", "snapshot_date", "published_at", "area", "employer_id",
    "employer_inn", "employer_ogrn", "employer_name", "name", "role", "sphere", "salary_from",
    "salary_to", "currency", "gross", "experience", "schedule", "employment", "key_skills",
    "description", "url",
)
SILVER_COLUMNS = (
    "source", "vacancy_id", "name", "published_at", "snapshot_date", "area", "experience",
    "skills", "salary_from", "salary_to", "currency", "gross", "salary_net_rub",
)
AMOUNT = "decimal(18,2)"


def clean(bronze, segment, rates, as_of):
    source = bronze.withColumn("source", F.lower(F.trim("source")))
    source = source.withColumn("vacancy_id", F.trim("vacancy_id"))
    source = source.join(F.broadcast(segment), ["source", "vacancy_id"], "left_semi")
    source = source.withColumn("_salary_from", F.trim("salary_from"))
    source = source.withColumn("_salary_to", F.trim("salary_to"))
    source = source.withColumn("salary_from", F.expr(f"try_cast(_salary_from AS {AMOUNT})"))
    source = source.withColumn("salary_to", F.expr(f"try_cast(_salary_to AS {AMOUNT})"))
    source = source.withColumn("published_at", F.expr("try_cast(published_at AS date)"))
    source = source.withColumn("snapshot_date", F.expr("try_cast(snapshot_date AS date)"))
    source = source.withColumn("currency", F.upper(F.trim("currency")))
    gross = F.lower(F.trim("gross"))
    source = source.withColumn("gross", F.when(gross.isin("true", "false"), gross.cast("boolean")))
    tokens = F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";")
    trimmed = F.transform(tokens, lambda token: F.trim(token))
    nonempty = F.filter(trimmed, lambda token: token != "")
    source = source.withColumn("skills", F.array_sort(F.array_distinct(nonempty)))
    source = source.join(F.broadcast(rates), ["published_at", "currency"], "left")

    lower, upper = F.col("salary_from"), F.col("salary_to")
    has_salary = (F.length(F.coalesce(F.col("_salary_from"), F.lit(""))) > 0) | (
        F.length(F.coalesce(F.col("_salary_to"), F.lit(""))) > 0
    )
    midpoint = F.when(lower.isNotNull() & upper.isNotNull(), (lower + upper) / 2).otherwise(
        F.coalesce(lower, upper)
    )
    ruble = F.col("currency").isin("RUR", "RUB")
    rate = F.when(ruble, F.lit(1)).otherwise(F.col("rub_per_unit"))
    coefficient = F.when(F.col("gross"), F.lit(Decimal("0.87"))).otherwise(F.lit(1))
    net = F.round(midpoint * rate * coefficient, 2).cast(AMOUNT)

    checks = {
        # Без имени и идентификатора запись нельзя связать с проверяемой вакансией.
        "required_fields": F.col("name").isNull() | (F.trim("name") == ""),
        # Повтор пары source/id увеличивает частоты каждого её стека.
        "duplicate_identity": F.count("*").over(Window.partitionBy("source", "vacancy_id")) > 1,
        # Нераспознанная или будущая дата помещает вакансию в неверную партицию.
        "publication_date": F.col("published_at").isNull() | (F.col("published_at") > F.lit(as_of)),
        # Проверяем, что непустая исходная строка не потеряла все навыки при разборе.
        "skill_tokens": (F.length(F.trim("key_skills")) > 0) & (F.size("skills") == 0),
        # Повтор навыка не должен порождать повторный вклад вакансии в комбинацию.
        "skill_duplicates_normalized": F.size(nonempty) > F.size("skills"),
        # Некорректная, неположительная или перевёрнутая вилка искажает медиану.
        "salary_bounds": has_salary & (
            ((F.length("_salary_from") > 0) & lower.isNull())
            | ((F.length("_salary_to") > 0) & upper.isNull())
            | (lower <= 0) | (upper <= 0) | (lower > upper)
        ),
        # Без курса или признака gross нельзя получить сопоставимую сумму на руки.
        "salary_currency_or_gross": has_salary & (rate.isNull() | F.col("gross").isNull()),
        # После пересчёта крайние значения могут указывать на ошибки единиц или валюты.
        "salary_net_range": has_salary & ~net.between(10_000, 2_000_000),
    }
    for name, check in checks.items():
        source = source.withColumn(name, F.coalesce(check, F.lit(False)))
    invalid_amount = F.col("salary_bounds") | F.col("salary_currency_or_gross") | F.col("salary_net_range")
    source = source.withColumn("salary_net_rub", F.when(~invalid_amount, net))
    return source, tuple(checks)


def quality(rows, checks):
    summary = rows.agg(
        F.count("*").alias("vacancies"),
        F.count("salary_net_rub").alias("salary_net_valid"),
        F.count_if(F.size("skills") == 0).alias("vacancies_without_skills"),
        *(F.count_if(F.col(name)).alias(name) for name in checks),
    ).first().asDict()
    affected = rows.where(F.greatest(*(F.col(name) for name in checks))).select("vacancy_id", *checks)
    summary["examples"] = [row.asDict() for row in affected.orderBy("vacancy_id").take(20)]
    return summary


def stack_metrics(silver, *, legacy=False):
    if legacy:
        low, high = F.col("salary_from"), F.col("salary_to")
        eligible = F.col("currency").isin("RUR", "RUB") & (F.col("gross") == F.lit(False))
        midpoint = F.when(low.isNotNull() & high.isNotNull(), (low + high) / 2).otherwise(F.coalesce(low, high))
        amount = F.when(eligible, midpoint)
    else:
        amount = F.col("salary_net_rub")

    singles = silver.select("skills", amount.alias("amount"), F.posexplode("skills").alias("i", "a"))
    pairs = singles.select("a", "i", "skills", "amount",
                           F.posexplode(F.slice("skills", F.col("i") + 2, F.size("skills"))).alias("j", "b"))
    triples = pairs.select("a", "b", "amount",
                           F.explode(F.slice("skills", F.col("i") + F.col("j") + 3, F.size("skills"))).alias("c"))
    stack_rows = singles.select(F.array("a").alias("skills"), "amount").unionByName(
        pairs.select(F.array("a", "b").alias("skills"), "amount")
    ).unionByName(triples.select(F.array("a", "b", "c").alias("skills"), "amount"))
    return stack_rows.groupBy("skills").agg(
        F.count("*").alias("vacancies_n"),
        F.count("amount").alias("salary_n"),
        F.median("amount").alias("median"),
    )


def gold_version(metrics, min_salary_n):
    return metrics.select(
        F.size("skills").alias("kind"), "skills", "vacancies_n", "salary_n",
        F.when(F.col("salary_n") >= min_salary_n, F.round("median", 2)).cast(AMOUNT).alias("median_net_rub"),
    )
