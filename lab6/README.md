# Лабораторная № 6 по пакетной обработке данных

Вариант «аналитики». Программа заполняет Bronze, Silver и Gold в Apache Iceberg, сверяет результаты PySpark с ДЗ № 3 и сравнивает снапшоты Gold с порогами 30 и 10 зарплат. [Отчёт PDF](report/lab6_report.pdf) · [Отчёт Markdown](REPORT.md) · [Доказательства прогона RustFS](evidence/s3-20261215-a/) · [Сверка с локальным прогоном](evidence/backend-comparison.json)

## Воспроизведение

Понадобятся Python 3.11, Java 21 и локальные файлы рабочего стенда `D:/rustfs-lab`.

- `data/it_vacancies_2024.csv` — полный исходный CSV.
- `lab3/generated/vacancies.jsonl` — вход варианта, сверяется с SHA-256 из `lab3/manifests/dataset.json`.
- `lab3/artifacts/validation-20261101/results/mrall/counts.csv` и `lab3/artifacts/analysis-20261101/results/salary_effects_full.csv` — эталоны ДЗ № 3. Подготовка исходного стенда описана в [README](../../../README.md).
- Для S3 нужен запущенный RustFS с бакетом `hh-lake` и существующий профиль `rc local` или переменные `LAB3_S3_ACCESS_KEY`, `LAB3_S3_SECRET_KEY` и, при необходимости, `LAB3_S3_ENDPOINT`.

Команды из корня рабочего стенда в PowerShell:

```powershell
$lab = 'submission/github/lab6'
python -m venv "$lab/.runtime/venv"
$py = "$lab/.runtime/venv/Scripts/python.exe"
& $py -m pip install -r "$lab/requirements.lock.txt"
$env:JAVA_HOME = (Get-Item (Get-Command java).Source).Directory.Parent.FullName

& $py -B -X utf8 "$lab/run.py" run --storage local --run-id local-demo
& $py -B -X utf8 "$lab/run.py" inspect --storage local --run-id local-demo

& $py -B -X utf8 "$lab/run.py" run --storage s3 --run-id s3-demo
& $py -B -X utf8 "$lab/run.py" inspect --storage s3 --run-id s3-demo
```

`run` требует новый идентификатор. В `.runtime/<run-id>/` сохраняются SQLite-каталог и результаты, а в локальном режиме также warehouse. В S3-режиме все три таблицы пишутся в `s3://hh-lake/lab6/<run-id>/`. `inspect` в новом процессе читает обе версии Gold и для S3 сохраняет перечень объектов. Параметр `--as-of YYYY-MM-DD` фиксирует дату проверки публикаций. По умолчанию используется текущая дата. Для другого рабочего каталога есть `--workspace`.

Тесты из корня стенда:

```powershell
& $py -B -m unittest discover -s artifacts/tests -p test_lab6.py -v
```

Исторические курсы сохранены в [fx_rates.csv](fx_rates.csv), поэтому вычисления используют только локальные входы и выбранное хранилище.
