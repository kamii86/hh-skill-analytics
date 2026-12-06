# ДЗ по пакетной обработке — вариант № 9

[Отчёт в PDF](REPORT.pdf) · [Текст отчёта](REPORT.md)

Для запуска нужны Python 3.12, JDK 17, доступ к PyPI и Maven Central и примерно 2 ГБ свободного места для таблиц и зависимостей. Команды запускаются из корня репозитория.

```bash
uv venv --python 3.12 .venv
source .venv/bin/activate
uv pip install -r lakehouse/requirements.txt
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"   # macOS
bash lakehouse/run.sh \
  --csv "$HOME/Downloads/Raw_Jobs.csv" \
  --output /tmp/hh-lakehouse-run
```

`--output` должен указывать на новый каталог. При повторном запуске укажите другой путь. Для уменьшения нагрузки можно добавить `--master 'local[2]'`. Точный CSV идентифицируется по SHA-256 в `results/hw3/input.json`.

| Файл в выходном каталоге | Содержимое |
|---|---|
| `layers.json` | Схемы, проверки качества, объёмы и партиции |
| `hw3_comparison.json` | Топ-10 и расхождения по всем историческим частотам и медианам |
| `versions.json` | История, снапшоты, ссылки на версии, результаты сравнения и топ-10 обеих версий |
| `silver_gold.zip` | Каталог SQLite и файлы Iceberg silver и gold, включая обе версии gold |

Абсолютные URI записаны в метаданных Iceberg. Для чтения архива распакуйте его по пути, указанному в `RESTORE.txt`. Архив включает данные silver и gold; bronze создаётся заново из исходного CSV.

Проверочные запросы для Spark SQL с каталогом `lake` указаны ниже.

```sql
SELECT * FROM lake.silver.vacancies.partitions;
SELECT * FROM lake.gold.skill_stacks.history;
SELECT * FROM lake.gold.skill_stacks.refs;
SELECT * FROM lake.gold.skill_stacks VERSION AS OF 'hw3'
WHERE stack_size = 1 ORDER BY vacancy_count DESC, stack LIMIT 10;
SELECT * FROM lake.gold.skill_stacks
WHERE stack_size = 1 ORDER BY vacancy_count DESC, stack LIMIT 10;
```

Файлы проверенного запуска от 6 декабря 2026 года находятся в [results/run](results/run).

Проверить содержимое архива можно без восстановления исходного пути. Скрипт
временно распаковывает архив и подставляет локальные пути при чтении Iceberg.

```bash
python -m lakehouse.read_archive lakehouse/results/run/silver_gold.zip
```
