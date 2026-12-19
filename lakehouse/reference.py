"""Воспроизводит ДЗ № 3 на локальном CSV с его исходным кодом."""

import argparse
import csv
import hashlib
import json
import os
from collections import Counter
from pathlib import Path


NAMES = ('skills', 'pairs', 'triples')


class LocalSource:
    def __init__(self, source, output):
        self.source = source
        self.output = output

    def get_object(self, **kwargs):
        return {'Body': self.source.open('rb')}

    def put_object(self, **kwargs):
        (self.output / kwargs['Key']).write_bytes(kwargs['Body'])


def reproduce(source, output):
    # Исторический модуль проверяет переменные при импорте. Локальный адаптер
    # реализует только чтение/запись файлов и не подключается к RustFS.
    os.environ.setdefault('S3_ACCESS_KEY', 'local-reference')
    os.environ.setdefault('S3_SECRET_KEY', 'local-reference')
    from src import mapreduce_baseline as old
    from src.salary_analysis import calculate, collect_data

    output.mkdir(parents=True, exist_ok=True)
    store = LocalSource(source, output)
    counters = [Counter() for _ in range(4)]
    seen_ids = set()
    for chunk in old.read_chunks(store, 5000):
        old.reducer(counters, old.mapper(chunk, seen_ids))

    for size, name, counter in zip(range(1, 4), NAMES, counters):
        columns = ['skill'] if size == 1 else [f'skill_{i}' for i in range(1, size + 1)]
        old.upload_results(store, counter, columns, f'{name}.csv')

    vacancies, support = collect_data(store)
    salary_samples = {}
    for metric in ('midpoint', 'lower'):
        salary_samples[metric] = sum(v[metric] is not None for v in vacancies)
        for size in range(1, 4):
            keys = [f'skill_{i}' for i in range(1, size + 1)]
            rows = calculate(vacancies, support, metric, size, min_n=3)
            rows.sort(key=lambda row: (-row['n'], *(row[key] for key in keys)))
            with (output / f'{metric}_{size}.csv').open('w', newline='', encoding='utf-8') as file:
                writer = csv.DictWriter(file, fieldnames=[*keys, 'n', 'combo_median'], extrasaction='ignore')
                writer.writeheader()
                writer.writerows(rows)

    with source.open('rb') as file:
        digest = hashlib.file_digest(file, 'sha256').hexdigest()
    metadata = {
        'hw3_commit': '5b989c9',
        'file': source.name,
        'bytes': source.stat().st_size,
        'sha256': digest,
        'stats': counters[-1],
        'combinations': [len(counter) for counter in counters[:3]],
        'salary_samples': salary_samples,
        'salary_analysis_min_n': 3,
    }
    (output / 'input.json').write_text(json.dumps(metadata, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(metadata, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--csv', required=True, type=Path)
    parser.add_argument('--output', type=Path, default=Path('lakehouse/results/hw3'))
    args = parser.parse_args()
    reproduce(args.csv, args.output)
