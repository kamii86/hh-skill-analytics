"""Поднимает Kafka и выполняет проверяемый прогон с остановкой Decision Service."""

import argparse
import csv
import json
import re
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

from .data import ANSWERS, COLUMNS, catalog_at, prepare, utc_now, write_jsonl

COMPOSE = ["docker", "compose", "-p", "hh-streaming", "-f",
           str(Path(__file__).with_name("compose.yaml"))]
KAFKA_BIN = "/opt/kafka/bin"


def docker(*args):
    return subprocess.run([*COMPOSE, *args], check=True, text=True,
                          capture_output=True, timeout=180)


def kafka(command, *args):
    return docker("exec", "-T", "kafka", f"{KAFKA_BIN}/{command}",
                  "--bootstrap-server", "kafka:29092", *args)


def wait_broker():
    for _ in range(25):
        try:
            kafka("kafka-topics.sh", "--list")
            return
        except subprocess.CalledProcessError:
            time.sleep(2)
    raise RuntimeError("Kafka не стала доступна")


def events(path, name):
    return [event for line in path.read_text().splitlines() if line.startswith("{")
            and (event := json.loads(line)).get("event") == name]


def group_offset(group, topic, log_file):
    result = kafka("kafka-consumer-groups.sh", "--describe", "--group", group)
    with log_file.open("a", encoding="utf-8") as file:
        file.write(f"\n{utc_now()} {group}\n{result.stdout}{result.stderr}")
    for line in result.stdout.splitlines():
        fields = line.split()
        if len(fields) >= 6 and fields[0] == group and fields[1] == topic:
            _, _, partition, committed, end, lag, *_ = fields
            if partition != "0":
                raise RuntimeError("Ожидалась одна партиция")
            if committed.isdecimal():
                return {"offset": int(committed), "end": int(end), "lag": int(lag)}
    return None


def wait_for(predicate, seconds, processes):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"Сервис завершился, код {process.returncode}. Проверьте журналы.")
        result = predicate()
        if result is not None:
            return result
        time.sleep(0.3)
    raise TimeoutError("Не дождались ожидаемого состояния")


def start(args, service, log_path):
    with log_path.open("w", encoding="utf-8") as output:
        return subprocess.Popen([sys.executable, "-m", "streaming.services", service, *args],
                                stdout=output, stderr=subprocess.STDOUT)


def verify(catalog, batch, output):
    table = catalog.load_table(ANSWERS)
    rows = table.scan(selected_fields=tuple(COLUMNS)).to_arrow().to_pylist()
    expected = {row["vacancy_id"] for row in batch}
    observed = Counter(row["vacancy_id"] for row in rows)
    integrity = {"sent": len(batch), "iceberg_rows": len(rows),
                 "missing": sorted(expected - observed.keys()),
                 "unexpected": sorted(observed.keys() - expected),
                 "duplicates": sorted(key for key, count in observed.items() if count > 1)}
    if integrity["missing"] or integrity["unexpected"] or integrity["duplicates"]:
        raise RuntimeError(f"Проверка Iceberg не прошла: {integrity}")
    with (output / "answers.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda row: row["vacancy_id"]))
    return integrity


def write_report(output, batch, stats):
    integrity = stats["result"]
    first, last = batch[0], batch[-1]
    report = f"""# Потоковая обработка вакансий

Нугаева Камилла, группа J3312, ИСУ 434674  
Вариант № 9 - мобильные разработчики

## Источник и модель

Я взяла {len(batch)} вакансий из silver предыдущего ДЗ. Сначала отсортировала
их по дате публикации и числовому ID по убыванию, затем оставила первую
запись с каждым точным описанием. Первая вакансия - {first['vacancy_id']}
от {first['published_at']}, последняя - {last['vacancy_id']} от {last['published_at']}.
Список для сверки лежит в [selection.jsonl](selection.jsonl).

Я выбрала regex-v1, чтобы локальный запуск одновременно с Kafka не зависел
от доступной памяти для LLM. Сервис приводит текст к нижнему регистру и
учитывает русские и английские варианты, словоформы и часть явных отрицаний.
Для грейда сначала проверяется заголовок. Если сигнала в заголовке нет,
проверяется описание. При неоднозначности сохраняется unknown. Для формата
приоритет имеют гибрид и удалённая работа. Дополнительная пауза составляет
**1 секунду на вакансию**. Эксперимент с 20 длинными описаниями пропущен
по условию для regex. Правила читают заголовок и полное описание.

## Kafka и Iceberg

Отправитель записал вакансии в `{stats['vacancies_topic']}`. Сервис группы
`{stats['decision_group']}` читал их по одной и отправлял результаты
в `{stats['answers_topic']}`. Ответ и offset вакансии фиксируются в одной
транзакции Kafka. Приёмник группы `{stats['sink_group']}` сохраняет ответы
в `streaming.answers` того же каталога SQLite, что и silver. Запись идёт
с обновлением по vacancy_id, затем приёмник подтверждает Kafka offset.

## Скорость и остановка

| Проверка | Результат |
|---|---:|
| Скорость без паузы на рестарт, вакансий/мин | {stats['rate_per_minute_active']:.2f} |
| Скорость со временем простоя, вакансий/мин | {stats['rate_per_minute_total']:.2f} |
| Простой, секунд | {stats['pause_seconds']:.1f} |
| Зафиксированный offset при остановке | {stats['stopped_offset']} |
| Offset после паузы | {stats['offset_after_pause']} |
| Первый прочитанный offset после рестарта | {stats['first_offset_after_restart']} |
| Лаг группы при остановке | {stats['broker_lag_at_stop']} |
| Финальный лаг группы | {stats['final_group_lag']} |

Я принудительно остановила Decision Service и запустила его заново с тем же
именем группы. Сервис продолжил с сохранённого offset. Лаг группы взят
из `kafka-consumer-groups.sh`. В [lag.jsonl](lag.jsonl) отдельно записана
разница между количеством отправленных вакансий и строками, подтверждёнными
в Iceberg. Исходный вывод утилиты лежит в [kafka-groups.log](kafka-groups.log).
Логи сервиса до и после остановки: [до](decision-before.log), [после](decision-after.log).

## Целостность

Отправлено {integrity['sent']} вакансий, в Iceberg прочитано {integrity['iceberg_rows']}
строк. Пропущено {len(integrity['missing'])}, лишних ID {len(integrity['unexpected'])},
повторяющихся ID {len(integrity['duplicates'])}. После сбоя потерь и повторов
не обнаружено. Итоговая выгрузка из Iceberg находится в [answers.csv](answers.csv),
а точные метрики и результаты сверки ID - в [metrics.json](metrics.json).
"""
    (output / "REPORT.md").write_text(report, encoding="utf-8")


def monitor(catalog, batch, args, output, group, sink_group, vacancies, answers, pause):
    logs = output / "kafka-groups.log"
    first_path, second_path = output / "decision-before.log", output / "decision-after.log"
    sink_path = output / "sink.log"
    samples, children = [], []

    def sample(phase):
        offsets = group_offset(group, vacancies, logs)
        persisted = sum(row["rows"] for row in events(sink_path, "iceberg_written"))
        if offsets:
            samples.append({"at": utc_now(), "phase": phase, **offsets,
                            "written": persisted, "end_to_end_lag": len(batch) - persisted})

    def wait_commits(path, count, phase, workers, timeout):
        next_sample = 0.0

        def check():
            nonlocal next_sample
            if time.monotonic() >= next_sample:
                sample(phase)
                next_sample = time.monotonic() + 10
            records = events(path, "decision_committed")
            return records if len(records) >= count else None

        return wait_for(check, timeout, workers)

    try:
        sender = start(args, "producer", output / "producer.log")
        children.append(sender)
        if sender.wait(timeout=90):
            raise RuntimeError("Отправитель завершился с ошибкой. Проверьте producer.log")
        sink = start(args, "sink", sink_path)
        children.append(sink)
        first = start(args, "decision", first_path)
        children.append(first)
        wait_commits(first_path, len(batch) // 2, "before_stop", [first, sink], len(batch) + 60)
        first.kill()
        first.wait(timeout=10)
        stopped = datetime.now().astimezone()
        before = group_offset(group, vacancies, logs)
        if not before or not 0 < before["offset"] < len(batch):
            raise RuntimeError(f"Остановка вне середины потока: {before}")
        sample("stopped")
        print(f"Decision Service остановлен на offset {before['offset']}; пауза {pause} с", flush=True)
        time.sleep(pause)
        after_pause = group_offset(group, vacancies, logs)
        if before != after_pause:
            raise RuntimeError(f"Offset изменился во время остановки: {before}, {after_pause}")
        restarted = datetime.now().astimezone()
        second = start(args, "decision", second_path)
        children.append(second)
        remaining = len(batch) - before["offset"]
        second_commits = wait_commits(second_path, remaining, "after_restart",
                                      [second, sink], remaining * 3 + 60)
        if second_commits[0]["offset"] != before["offset"]:
            raise RuntimeError("После рестарта сервис прочитал не тот offset")
        expected_sink_offset = len(batch)
        # Транзакционные маркеры тоже занимают Kafka offsets. Поэтому у sink
        # ожидается число строк, а не равенство его offset числу вакансий.
        wait_for(lambda: True if sum(row["rows"] for row in events(sink_path, "iceberg_written"))
                 == expected_sink_offset else None, 60, [sink, second])
        sample("finished")
        kafka_sink = group_offset(sink_group, answers, logs)
        if samples[-1]["lag"] or samples[-1]["end_to_end_lag"] or not kafka_sink:
            raise RuntimeError("Поток остановился с остатком")
        first_commits = events(first_path, "decision_committed")
        offsets = [row["offset"] for row in first_commits + second_commits]
        # SIGKILL может произойти между коммитом и записью журнала.
        absent_from_log = sorted(set(range(len(batch))) - set(offsets))
        if len(offsets) != len(set(offsets)) or absent_from_log not in ([], [before["offset"] - 1]):
            raise RuntimeError(f"Непоследовательные offsets в журнале: {absent_from_log}")
        begin = datetime.fromisoformat(events(first_path, "decision_started")[0]["at"])
        finish = datetime.fromisoformat(second_commits[-1]["at"])
        total_seconds = (finish - begin).total_seconds()
        downtime = (restarted - stopped).total_seconds()
        result = {"vacancies_topic": vacancies, "answers_topic": answers,
                  "decision_group": group, "sink_group": sink_group,
                  "pause_seconds": downtime, "wall_time_seconds": total_seconds,
                  "active_time_seconds": total_seconds - downtime,
                  "rate_per_minute_active": len(batch) * 60 / (total_seconds - downtime),
                  "rate_per_minute_total": len(batch) * 60 / total_seconds,
                  "stopped_offset": before["offset"], "offset_after_pause": after_pause["offset"],
                  "first_offset_after_restart": second_commits[0]["offset"],
                  "first_vacancy_after_restart": second_commits[0]["vacancy_id"],
                  "end_offset": samples[-1]["offset"], "final_group_lag": samples[-1]["lag"],
                  "broker_lag_at_stop": before["lag"], "final_sink_group": kafka_sink,
                  "result": verify(catalog, batch, output)}
        write_jsonl(output / "lag.jsonl", samples)
        (output / "metrics.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        write_report(output, batch, result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    finally:
        for process in children:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--pause", type=int, default=120)
    parser.add_argument("--prepare-only", action="store_true")
    args = parser.parse_args()
    if args.pause < 1:
        parser.error("--pause должен быть положительным")
    output = args.output.resolve()
    catalog = catalog_at(args.lakehouse)
    batch = prepare(catalog)
    output.mkdir(parents=True, exist_ok=False)
    batch_file = output / "batch.jsonl"
    write_jsonl(batch_file, batch)
    write_jsonl(output / "selection.jsonl",
                ({key: row[key] for key in ("vacancy_id", "published_at")} for row in batch))
    print(f"Из silver отобрано {len(batch)} вакансий", flush=True)
    if args.prepare_only:
        return
    try:
        started = docker("up", "-d")
        (output / "docker.log").write_text(started.stdout + started.stderr)
    except subprocess.CalledProcessError as error:
        (output / "docker.log").write_text(error.stdout + error.stderr)
        raise RuntimeError(error.stderr.strip()) from error
    wait_broker()
    suffix = re.sub(r"[^a-zA-Z0-9]", "", utc_now())[:20]
    vacancies, answers = f"vacancies.{suffix}", f"answers.{suffix}"
    group, sink_group = f"hh-decision-{suffix}", f"hh-iceberg-{suffix}"
    for topic in (vacancies, answers):
        kafka("kafka-topics.sh", "--create", "--topic", topic, "--partitions", "1",
              "--replication-factor", "1")
    (output / "topics.log").write_text(
        "\n".join(kafka("kafka-topics.sh", "--describe", "--topic", topic).stdout
                  for topic in (vacancies, answers)))
    service_args = ["--vacancies", vacancies, "--answers", answers, "--decision-group", group,
                    "--sink-group", sink_group, "--batch", str(batch_file),
                    "--lakehouse", str(args.lakehouse.resolve())]
    monitor(catalog, batch, service_args, output, group, sink_group, vacancies, answers, args.pause)


if __name__ == "__main__":
    main()
