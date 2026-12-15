# Лабораторная № 7 по потоковой обработке данных

Вариант «аналитики». Отправитель публикует 150 вакансий, Decision Service получает грейд и формат работы от локальной модели, приёмник сохраняет ответы в Iceberg. [PDF-отчёт](report/lab7_report.pdf) · [Выгрузка из Iceberg](answers.csv) · [Доказательства прогона](evidence/stream7a/)

## Вход и хранилище

Используется существующий SQLite-каталог S3-прогона ДЗ № 6 `s3-20261215-a` и локальный RustFS с бакетом `hh-lake`. `experiment.py prepare` читает ID, названия и даты из Silver и добавляет исходные описания из Bronze. Список сортируется по дате и числовому ID по убыванию. Из одинаковых описаний остаётся первое, затем отбираются 150 записей. В `.runtime/<run-id>/` сохраняется JSONL для отправителя. В комплект сдачи входит только манифест с хешами описаний.

В том же каталоге Iceberg для каждого прогона создаётся таблица `vacancies.lab7_answers_<run-id>`. Файлы новой таблицы лежат в `s3://hh-lake/lab7/<run-id>/answers`. Структура CSV совпадает со [схемой ответов](schemas/answers.json).

## Локальный запуск

Команды для PowerShell из `D:/rustfs-lab`. Требуются Python 3.11, рабочий стенд ДЗ № 6, запущенный RustFS и Docker Desktop. Нужны свободные порты 19092 и 18087. Для CPU-инференса использованы [llama.cpp b12644](https://github.com/ggml-org/llama.cpp/releases/download/b12644/llama-b12644-bin-win-cpu-x64.zip) и [Qwen2.5 0.5B Instruct GGUF Q4_K_M](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF). Проверенные SHA-256 сохранены вместе с доказательствами.

```powershell
$lab = 'submission/github/lab7'
$run = 'demo7a'
python -m venv "$lab/.runtime/venv"
$py = "$lab/.runtime/venv/Scripts/python.exe"
& $py -m pip install -r "$lab/requirements.txt"
docker compose -f "$lab/compose.yaml" -p "de-lab7-$run" up -d
```

Распакованный `llama-server.exe` и файл GGUF разместить в `.runtime/llama/` и `.runtime/` соответственно. В отдельном сеансе PowerShell из корня стенда запустить модель:

```powershell
$lab = 'submission/github/lab7'
& "$lab/.runtime/llama/llama-server.exe" --model "$lab/.runtime/qwen2.5-0.5b-instruct-q4_k_m.gguf" --host 127.0.0.1 --port 18087 --threads 6 --ctx-size 4096 --parallel 1 --n-gpu-layers 0
```

В первом сеансе:

```powershell
& $py -B -X utf8 "$lab/experiment.py" prepare $run
& $py -B -X utf8 "$lab/benchmark.py" $run
& $py -B -X utf8 "$lab/experiment.py" run $run --backend llm
```

`benchmark.py` сравнивает обработку полного текста и нарезку на 20 вручную размеченных записях. Обычный режим выделяет явные признаки формата и ограничивает варианты ответа модели по этим признакам. Ключ `--baseline` повторяет первый опыт со всеми четырьмя вариантами без такого ограничения.

Для каждого нового прогона использовать новый `$run` и отдельный Docker Compose проект. В обоих топиках одна партиция. Отправитель дожидается подтверждения Kafka, Decision Service фиксирует offset после подтверждённой публикации ответа, а Consumer фиксирует offset после записи в Iceberg. Приёмник держит множество уже сохранённых ID и восстанавливает его из таблицы после перезапуска. Контроллер принудительно завершает только Decision Service и запускает его снова через 120 секунд с той же группой.

Новые выгрузки сохраняются в `evidence/<run-id>/answers.csv`. Файл `answers.csv` в корне `lab7` относится к сдаваемому прогону `stream7a`.

На машине, где модель и Kafka вместе превышают доступную память, `--backend regex` использует локальные правила и задержку 1,5 секунды. Для этого режима `benchmark.py` пропускается. Проверки схем, отбора, чанков и повторной записи выполняются из корня рабочего стенда:

```powershell
& $py -B -m unittest discover -s artifacts/tests -p test_lab7.py -v
```
