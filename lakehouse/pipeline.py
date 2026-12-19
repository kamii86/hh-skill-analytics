"""Локальный Iceberg Lakehouse для мобильных разработчиков (вариант № 9)."""

import argparse
import csv
import hashlib
import json
import sqlite3
from itertools import chain, combinations
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit
from zipfile import ZIP_DEFLATED, ZipFile

from pyiceberg.catalog.sql import SqlCatalog
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

from src.vacancy_quality import EXCLUDED_VACANCIES
from src.variant_filter import is_mobile_developer, normalize_skills


BRONZE = "lake.bronze.vacancies"
SILVER = "lake.silver.vacancies"
GOLD = "lake.gold.skill_stacks"
REFERENCE = Path(__file__).parent / "results" / "hw3"
FIELDS = ["№", "id", "title", "salary", "experience", "job_type", "description",
          "key_skills", "company", "location", "date_of_post", "type"]
STACK = T.ArrayType(T.StringType(), containsNull=False)
SALARY = r"^от\s+([0-9][0-9 ]*)(?:\s+до\s+([0-9][0-9 ]*))?\s+rur$"
RUB_OFFER = r"^(?:от\s+)?([0-9][0-9 ]*)(?:\s+до\s+([0-9][0-9 ]*))?\s+rur$"


def skill_stacks(skills):
    return [list(stack) for stack in chain.from_iterable(
        combinations(skills, size) for size in (1, 2, 3)
    )]


def save_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n")


def collect_rows(frame):
    return [row.asDict(recursive=True) for row in frame.collect()]


def open_catalogs(root, master):
    db = root / "catalog.sqlite"
    warehouse = (root / "warehouse").as_uri()
    catalog = SqlCatalog("lake", uri=f"sqlite:///{db}", warehouse=warehouse)
    for namespace in ("bronze", "silver", "gold"):
        catalog.create_namespace(namespace)

    spark = (SparkSession.builder.master(master).appName("HH Lakehouse")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lake.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
             .config("spark.sql.catalog.lake.uri", f"jdbc:sqlite:{db}")
             .config("spark.sql.catalog.lake.jdbc.schema-version", "V0")
             .config("spark.sql.catalog.lake.warehouse", warehouse)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "12")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return catalog, spark


def ingest(spark, source):
    schema = T.StructType([T.StructField(name, T.StringType()) for name in FIELDS])
    raw = (spark.read.schema(schema).option("header", True).option("sep", ";")
           .option("quote", '"').option("escape", '"').option("multiLine", True)
           .option("mode", "FAILFAST").csv(str(source)))
    raw.repartition(8).writeTo(BRONZE).using("iceberg").tableProperty(
        "write.format.default", "parquet").create()


def prepare(spark):
    segment = F.udf(is_mobile_developer, T.BooleanType())
    skills = F.udf(normalize_skills, STACK)
    raw = spark.table(BRONZE)
    selected = (raw.withColumn("source_order", F.expr("try_cast(`№` AS BIGINT)"))
                .withColumn("vacancy_id", F.trim("id"))
                .withColumn("published_at", F.to_date(
                    F.try_to_timestamp("date_of_post", F.lit("dd.MM.yyyy"))))
                .withColumn("skills", skills("key_skills"))
                .where(segment("title"))
                .where(~F.coalesce(F.col("vacancy_id"), F.lit("")).isin(*EXCLUDED_VACANCIES)))
    salary = F.lower(F.trim(F.regexp_replace("salary", r"[\s\u00a0]+", " ")))
    selected = selected.withColumn("salary_clean", salary)
    for name, pattern in (("offer", RUB_OFFER), ("hw3", SALARY)):
        for edge, group in (("lower", 1), ("upper", 2)):
            selected = selected.withColumn(
                f"{name}_{edge}_text",
                F.regexp_replace(F.regexp_extract("salary_clean", pattern, group), " ", ""))
            selected = selected.withColumn(f"{name}_{edge}", F.expr(f"try_cast({name}_{edge}_text AS DOUBLE)"))
    lower, upper = F.col("offer_lower"), F.col("offer_upper")
    upper_only = F.col("salary_clean").rlike(r"^до [0-9][0-9 ]* rur$")
    upper_only_value = F.regexp_replace(F.regexp_extract(
        "salary_clean", r"^до ([0-9][0-9 ]*) rur$", 1), " ", "")
    selected = selected.withColumn("upper_only_text", upper_only_value)
    selected = (selected
                .withColumn("salary_gross_rub", F.when(upper_only, F.expr("try_cast(upper_only_text AS DOUBLE)"))
                            .when(lower.isNotNull() & upper.isNotNull(), (lower + upper) / 2)
                            .otherwise(lower)))
    return selected


def make_silver(spark, selected):
    gross = F.col("salary_gross_rub")
    lower, upper = F.col("offer_lower"), F.col("offer_upper")
    # Пустой или нечисловой ID мешает посчитать уникальные вакансии.
    valid_id = F.coalesce(F.col("vacancy_id").rlike(r"^[0-9]+$"), F.lit(False))
    # Дата нужна для партиции. Будущая дата указывает на ошибку источника.
    valid_date = F.col("published_at").isNotNull() & (F.col("published_at") <= F.current_date())
    # Пустые навыки, повторы или нарушение порядка ломают ключи комбинаций.
    valid_skills = ((F.size("skills") > 0) &
                    (F.col("skills") == F.sort_array(F.array_distinct("skills"))) &
                    ~F.exists("skills", lambda skill: F.trim(skill) == ""))
    # Инвертированные границы и выход из диапазона ловят ошибочные зарплаты.
    # Вакансия остаётся в счётчике, зарплата исключается из расчёта медианы.
    minimum, maximum = F.least(lower, upper, gross), F.greatest(lower, upper, gross)
    valid_salary = (gross.isNotNull() & minimum.between(10000, 2000000) &
                    maximum.between(10000, 2000000) & (upper.isNull() | (lower <= upper)))
    # Без порядкового номера нельзя надёжно выбрать первую строку дубликата.
    valid_order = F.col("source_order").isNotNull()
    checks = {"invalid_id": ~valid_id, "invalid_date": ~valid_date,
              "empty_or_invalid_skills": ~valid_skills,
              "invalid_rub_salary": gross.isNotNull() & ~valid_salary,
              "missing_or_unsupported_salary": gross.isNull(), "invalid_source_order": ~valid_order}
    quality = selected.agg(F.count("*").alias("segment_rows"),
                           *(F.count(F.when(flag, 1)).alias(key) for key, flag in checks.items())).first().asDict()
    dedup = Window.partitionBy("vacancy_id").orderBy("source_order")
    # При повторе ID сохраняем первую запись CSV, как в ДЗ № 3.
    retained = (selected.where(valid_id & valid_order)
                .withColumn("duplicate_rank", F.row_number().over(dedup))
                .where("duplicate_rank = 1"))
    quality["duplicate_rows"] = (quality["segment_rows"] -
                                 selected.where(~(valid_id & valid_order)).count() - retained.count())
    annual = gross * 12
    tax = F.least(annual, F.lit(5_000_000)) * 0.13 + F.greatest(annual - 5_000_000, F.lit(0)) * 0.15
    lower_old, upper_old = F.col("hw3_lower"), F.col("hw3_upper")
    legacy_valid = upper_old.isNull() | (lower_old <= upper_old)
    silver = (retained.where(valid_date & valid_skills)
              .select("source_order", "vacancy_id", "title", "company", "location", "description",
                      "experience", "job_type", "type", "published_at", "skills",
                      F.col("salary").alias("salary_raw"),
                      F.when(valid_salary, gross).alias("salary_gross_rub"),
                      F.when(valid_salary, F.round(gross - tax / 12, 2)).alias("salary_net_rub"),
                      F.when(legacy_valid, lower_old).alias("hw3_lower"),
                      F.when(legacy_valid, (lower_old + upper_old) / 2).alias("hw3_midpoint")))
    silver.writeTo(SILVER).using("iceberg").partitionedBy(F.months("published_at")).create()
    quality["silver_rows"] = spark.table(SILVER).count()
    return quality


def aggregate(spark):
    stacks = F.udf(skill_stacks, T.ArrayType(STACK))
    return (spark.table(SILVER)
            .select(F.explode(stacks("skills")).alias("stack"), "salary_net_rub", "hw3_lower", "hw3_midpoint")
            .groupBy("stack").agg(
                F.count("*").alias("vacancy_count"),
                F.count("salary_net_rub").alias("salary_count"),
                F.median("salary_net_rub").alias("net_median"),
                F.count("hw3_lower").alias("lower_count"),
                F.median("hw3_lower").alias("lower_median"),
                F.count("hw3_midpoint").alias("midpoint_count"),
                F.median("hw3_midpoint").alias("midpoint_median"))
            .withColumn("stack_size", F.size("stack")))


def gold_version(aggregated, threshold):
    return aggregated.select("stack_size", "stack", "vacancy_count", "salary_count",
                             F.when(F.col("salary_count") >= threshold, F.col("net_median"))
                             .alias("median_net_rub"))


def reference_rows(filename, size, salary=False):
    with (REFERENCE / filename).open(encoding="utf-8", newline="") as file:
        rows = list(csv.DictReader(file))
    keys = [f"skill_{index + 1}" for index in range(size)] if size > 1 or salary else ["skill"]
    count = "n" if salary else "count"
    rows = [(tuple(row[key] for key in keys), int(row[count]),
             float(row["combo_median"]) if salary else None) for row in rows]
    return sorted(rows, key=lambda row: (-row[1], row[0]))


def verify_hw3(aggregated):
    result = {}
    for size, name in enumerate(("skills", "pairs", "triples"), 1):
        segment = aggregated.where(F.col("stack_size") == size)
        checks = [("count", f"{name}.csv", "vacancy_count", None),
                  ("lower", f"lower_{size}.csv", "lower_count", "lower_median"),
                  ("midpoint", f"midpoint_{size}.csv", "midpoint_count", "midpoint_median")]
        result[name] = {}
        for label, file, count, median in checks:
            old = reference_rows(file, size, salary=median is not None)
            ranked = segment.where(F.col(count) >= (3 if median else 1))
            records = (ranked.select("stack", F.col(count).alias("n"),
                                     (F.round(F.col(median), 2) if median else F.lit(None)).alias("median"))
                       .orderBy(F.desc("n"), "stack").collect())
            new = [(tuple(row.stack), row.n, row.median) for row in records]
            old_values = {row[0]: row[1:] for row in old}
            new_values = {row[0]: row[1:] for row in new}
            differing = [{"stack": stack, "hw3": old_values.get(stack), "spark": new_values.get(stack)}
                         for stack in sorted(old_values.keys() | new_values.keys())
                         if old_values.get(stack) != new_values.get(stack)]
            result[name][label] = {"hw3_top10": old[:10], "spark_top10": new[:10],
                                  "top10_match": old[:10] == new[:10], "different_rows": differing}
    return result


def compare_versions(spark):
    previous = spark.sql(f"SELECT * FROM {GOLD} VERSION AS OF 'hw3'")
    current = spark.table(GOLD)
    joined = previous.alias("old").join(current.alias("new"), ["stack_size", "stack"], "full")
    summary = (joined.groupBy("stack_size")
               .agg(F.count("*").alias("stacks"),
                    F.count("old.median_net_rub").alias("with_median_hw3"),
                    F.count("new.median_net_rub").alias("with_median_current"),
                    F.count(F.when(F.col("old.median_net_rub").isNull() &
                                   F.col("new.median_net_rub").isNotNull(), 1)).alias("new_medians"),
                    F.count(F.when(~F.col("old.vacancy_count").eqNullSafe(F.col("new.vacancy_count")) |
                                   ~F.col("old.salary_count").eqNullSafe(F.col("new.salary_count")), 1))
                    .alias("changed_counts"),
                    F.count(F.when(F.col("old.median_net_rub").isNotNull() &
                                   ~F.col("old.median_net_rub").eqNullSafe(F.col("new.median_net_rub")), 1))
                    .alias("changed_existing_medians")).orderBy("stack_size"))
    examples = (joined.where(F.col("old.median_net_rub").isNull() & F.col("new.median_net_rub").isNotNull())
                .select("stack_size", "stack", "new.salary_count", "new.median_net_rub")
                .orderBy("stack_size", F.desc("salary_count"), "stack"))
    top = {}
    for size in (1, 2, 3):
        top[size] = {label: collect_rows(frame.where(F.col("stack_size") == size)
                                         .orderBy(F.desc("vacancy_count"), "stack").limit(10))
                     for label, frame in (("hw3", previous), ("current", current))}
    return {"summary": collect_rows(summary), "new_medians": collect_rows(examples), "top10": top}


def archive_tables(root, catalog):
    with TemporaryDirectory(dir=root) as temporary:
        archive_db = Path(temporary) / "catalog.sqlite"
        with sqlite3.connect(root / "catalog.sqlite") as source, sqlite3.connect(archive_db) as target:
            source.backup(target)
            target.execute("DELETE FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ?",
                           ("lake", "bronze"))
            target.execute("DELETE FROM iceberg_namespace_properties WHERE catalog_name = ? AND namespace = ?",
                           ("lake", "bronze"))
        with ZipFile(root / "silver_gold.zip", "w", ZIP_DEFLATED) as archive:
            archive.write(archive_db, "catalog.sqlite")
            for table_name in (SILVER, GOLD):
                table = catalog.load_table(table_name.split(".", 1)[1])
                location = Path(unquote(urlsplit(table.location()).path))
                for file in sorted(location.rglob("*")):
                    if file.is_file() and not file.name.startswith("."):
                        archive.write(file, file.relative_to(root))
            archive.writestr("RESTORE.txt", f"Распакуйте в новый каталог по исходному пути {root}\n"
                             "Метаданные Iceberg содержат абсолютные URI. В архиве данные silver и gold.\n")


def run(source, root, master):
    if not source.is_file():
        raise FileNotFoundError(source)
    with source.open("rb") as file:
        source_sha256 = hashlib.file_digest(file, "sha256").hexdigest()
    reference = json.loads((REFERENCE / "input.json").read_text())
    if source_sha256 != reference["sha256"]:
        raise ValueError("CSV отличается от исходника, использованного для сверки с ДЗ № 3")
    root.mkdir(parents=True, exist_ok=False)
    catalog, spark = open_catalogs(root, master)
    try:
        ingest(spark, source)
        bronze_rows = spark.table(BRONZE).count()
        if bronze_rows != reference["stats"]["total_rows"]:
            raise RuntimeError(f"CSV: ожидалось {reference['stats']['total_rows']} строк, записано {bronze_rows}")
        selected = prepare(spark).cache()
        quality = make_silver(spark, selected)
        selected.unpersist()
        aggregated = aggregate(spark).cache()
        verification = verify_hw3(aggregated)
        gold_version(aggregated, 30).writeTo(GOLD).using("iceberg").create()
        spark.sql(f"ALTER TABLE {GOLD} CREATE TAG hw3")
        gold_version(aggregated, 10).writeTo(GOLD).overwrite(F.lit(True))
        versions = compare_versions(spark)
        history = spark.sql(f"SELECT * FROM {GOLD}.history ORDER BY made_current_at")
        history.show(truncate=False)
        versions["history"] = collect_rows(history)
        versions["snapshots"] = collect_rows(spark.sql(f"SELECT * FROM {GOLD}.snapshots"))
        versions["refs"] = collect_rows(spark.sql(f"SELECT * FROM {GOLD}.refs"))
        bronze = catalog.load_table("bronze.vacancies")
        silver = catalog.load_table("silver.vacancies")
        gold = catalog.load_table("gold.skill_stacks")
        versions["pyiceberg_snapshots"] = [s.snapshot_id for s in gold.snapshots()]
        refs = {row["name"]: row["snapshot_id"] for row in versions["refs"]}
        if len(versions["history"]) != 2 or refs["main"] == refs["hw3"]:
            raise RuntimeError("Ожидались две разные версии gold")
        if {refs["main"], refs["hw3"]} != set(versions["pyiceberg_snapshots"]):
            raise RuntimeError("Spark SQL и PyIceberg видят разные снапшоты")
        if any(row["changed_counts"] or row["changed_existing_medians"] for row in versions["summary"]):
            raise RuntimeError("Изменение порога повлияло на ранее рассчитанные значения")
        partitions = collect_rows(spark.sql(f"SELECT * FROM {SILVER}.partitions"))
        save_json(root / "layers.json", {
            "csv_sha256": source_sha256, "bronze_rows": bronze_rows,
            "bronze_schema": str(bronze.schema()), "silver_schema": str(silver.schema()),
            "silver_partition_spec": str(silver.spec()), "silver_partitions": partitions,
            "quality": quality, "gold_rows": spark.table(GOLD).count(),
        })
        save_json(root / "hw3_comparison.json", verification)
        save_json(root / "versions.json", versions)
    finally:
        spark.stop()
    archive_tables(root, catalog)
    print(f"Готово: {root / 'silver_gold.zip'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--master", default="local[4]")
    args = parser.parse_args()
    run(args.csv.resolve(), args.output.resolve(), args.master)
