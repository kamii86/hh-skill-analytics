"""Три процесса обработки вакансий через Kafka."""

import argparse
import json
from pathlib import Path
from time import monotonic

import pyarrow as pa
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from jsonschema import Draft202012Validator

from .data import ANSWERS, answer_schema, catalog_at, read_jsonl, utc_now
from .model import NAME, infer

SCHEMAS = Path(__file__).with_name("schemas")
VALIDATORS = {name: Draft202012Validator(json.loads((SCHEMAS / f"{name}.json").read_text()),
                                        format_checker=Draft202012Validator.FORMAT_CHECKER)
              for name in ("vacancies", "answers")}


def log(event, **details):
    print(json.dumps({"at": utc_now(), "event": event, **details}, ensure_ascii=False), flush=True)


def decode(message, schema):
    result = json.loads(message.value())
    VALIDATORS[schema].validate(result)
    return result


def send(producer, topic, schema, item):
    VALIDATORS[schema].validate(item)
    producer.produce(topic, key=str(item["vacancy_id"]).encode(),
                     value=json.dumps(item, ensure_ascii=False).encode())


def producer(args):
    broker = Producer({"bootstrap.servers": args.broker, "enable.idempotence": True})
    batch = read_jsonl(args.batch)
    failures = []
    for row in batch:
        item = {key: row[key] for key in ("vacancy_id", "name", "description")}
        item["sent_at"] = utc_now()
        VALIDATORS["vacancies"].validate(item)
        broker.produce(args.vacancies, key=str(item["vacancy_id"]).encode(),
                       value=json.dumps(item, ensure_ascii=False).encode(),
                       on_delivery=lambda error, _: failures.append(str(error)) if error else None)
        broker.poll(0)
    if broker.flush(30) or failures:
        raise RuntimeError(f"Ошибка доставки вакансий: {failures}")
    log("produced", rows=len(batch))


def consumer_for(args, topic, group):
    client = Consumer({"bootstrap.servers": args.broker, "group.id": group,
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
    client.subscribe([topic])
    return client


def poll(client, seconds):
    msg = client.poll(seconds)
    if msg is not None and msg.error():
        raise KafkaException(msg.error())
    return msg


def decision(args):
    writer = Producer({"bootstrap.servers": args.broker, "transactional.id": args.decision_group})
    writer.init_transactions(45)
    reader = consumer_for(args, args.vacancies, args.decision_group)
    try:
        log("decision_started", group=args.decision_group)
        while True:
            msg = poll(reader, 0.5)
            if msg is None:
                continue
            vacancy = decode(msg, "vacancies")
            log("inference_started", offset=msg.offset(), vacancy_id=vacancy["vacancy_id"])
            grade, work_format = infer(vacancy["name"], vacancy["description"])
            answer = {"vacancy_id": vacancy["vacancy_id"], "grade": grade,
                      "work_format": work_format, "model": NAME, "answered_at": utc_now()}
            writer.begin_transaction()
            send(writer, args.answers, "answers", answer)
            next_offset = TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)
            writer.send_offsets_to_transaction([next_offset], reader.consumer_group_metadata(), 30)
            writer.commit_transaction(30)
            log("decision_committed", offset=msg.offset(), vacancy_id=vacancy["vacancy_id"])
    finally:
        reader.close()


def sink(args):
    catalog = catalog_at(args.lakehouse)
    if ("streaming",) not in catalog.list_namespaces():
        catalog.create_namespace("streaming")
    schema = answer_schema()
    table = catalog.create_table_if_not_exists(ANSWERS, schema=schema)
    reader = consumer_for(args, args.answers, args.sink_group)
    pending = {}
    last = None
    oldest = 0.0
    try:
        while True:
            msg = poll(reader, 0.5)
            if msg is not None:
                if not pending:
                    oldest = monotonic()
                answer = decode(msg, "answers")
                pending[answer["vacancy_id"]] = answer
                last = msg
            if pending and (len(pending) >= 10 or monotonic() - oldest >= 4):
                table.upsert(pa.Table.from_pylist(list(pending.values()), schema=schema),
                             join_cols=["vacancy_id"])
                committed = reader.commit(message=last, asynchronous=False)
                for partition in committed:
                    if partition.error:
                        raise KafkaException(partition.error)
                log("iceberg_written", offset=last.offset(), rows=len(pending),
                    snapshot_id=table.current_snapshot().snapshot_id)
                pending.clear()
    finally:
        reader.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("service", choices=("producer", "decision", "sink"))
    parser.add_argument("--broker", default="127.0.0.1:19092")
    parser.add_argument("--vacancies", required=True)
    parser.add_argument("--answers", required=True)
    parser.add_argument("--decision-group", required=True)
    parser.add_argument("--sink-group", required=True)
    parser.add_argument("--batch", type=Path, required=True)
    parser.add_argument("--lakehouse", type=Path, required=True)
    args = parser.parse_args()
    {"producer": producer, "decision": decision, "sink": sink}[args.service](args)
