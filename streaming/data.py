"""Отбор из silver и проверка записей Iceberg."""

import json
from datetime import datetime, timezone

SILVER = "silver.vacancies"
ANSWERS = "streaming.answers"
COLUMNS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]


def answer_schema():
    import pyarrow as pa

    return pa.schema([pa.field("vacancy_id", pa.int64(), nullable=False),
                      *(pa.field(name, pa.string()) for name in COLUMNS[1:])])


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def catalog_at(root):
    from pyiceberg.catalog.sql import SqlCatalog

    root = root.resolve()
    if not (root / "catalog.sqlite").is_file():
        raise FileNotFoundError(f"Каталог ДЗ № 6 отсутствует: {root / 'catalog.sqlite'}")
    return SqlCatalog("lake", uri=f"sqlite:///{root / 'catalog.sqlite'}",
                      warehouse=(root / "warehouse").as_uri())


def prepare(catalog, limit=150):
    columns = ("vacancy_id", "title", "description", "published_at")
    rows = catalog.load_table(SILVER).scan(selected_fields=columns).to_arrow().to_pylist()
    return select_vacancies(rows, limit)


def select_vacancies(rows, limit=150):
    if limit < 150:
        raise ValueError("Нужно отобрать не менее 150 вакансий")
    rows.sort(key=lambda row: (row["published_at"], int(row["vacancy_id"])), reverse=True)
    selected, descriptions = [], set()
    for row in rows:
        description = row["description"]
        if description in descriptions:
            continue
        if not isinstance(description, str):
            raise ValueError(f"Описание отсутствует у вакансии {row['vacancy_id']}")
        descriptions.add(description)
        selected.append({"vacancy_id": int(row["vacancy_id"]), "name": row["title"],
                         "description": description, "published_at": row["published_at"].isoformat()})
        if len(selected) == limit:
            return selected
    raise ValueError(f"После дедупликации осталось {len(selected)} вакансий")


def write_jsonl(path, rows):
    with path.open("w", encoding="utf-8") as file:
        for row in rows:
            file.write(json.dumps(row, ensure_ascii=False) + "\n")


def read_jsonl(path):
    with path.open(encoding="utf-8") as file:
        return [json.loads(line) for line in file]
