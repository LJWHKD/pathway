"""
Pathway 消费 Kafka → 处理 → 写回 Kafka

用法示例（在 mytest 目录下）：
  docker compose run --rm pathway bash -lc "
    python pathway_app.py \
      --bootstrap kafka:9092 \
      --input-topic input_topic \
      --output-topic output_topic \
      --autocommit-ms 100 \
      --parallel-readers 1 \
      --format json
  "

参数重点：
  --autocommit-ms        connector mini-batch 推进周期（直接影响延迟）
  --parallel-readers     并行 reader 数（建议 ≤ topic partitions 且 ≤ pathway 线程数）
  --threads              Pathway 线程数（默认 4，可按 CPU 调整）
  --format               json/raw/plaintext（测试建议 json，方便携带 send_ts_ns）
"""

from __future__ import annotations

import argparse
import os
import pathway as pw


class InputSchema(pw.Schema):
    seq: int
    send_ts_ns: int
    payload: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pathway Kafka pipeline")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    parser.add_argument("--input-topic", default="input_topic")
    parser.add_argument("--output-topic", default="output_topic")
    parser.add_argument("--format", choices=["json", "raw", "plaintext"], default="json")
    parser.add_argument("--autocommit-ms", type=int, default=100, help="commit_duration_ms for Kafka reader")
    parser.add_argument("--parallel-readers", type=int, default=None, help="Kafka reader 并行数")
    parser.add_argument("--threads", type=int, default=4, help="Pathway 工作线程数")
    parser.add_argument("--with-metadata", action="store_true", help="读取 Kafka metadata（含 offset/partition/timestamp）")
    return parser.parse_args()


def build_pipeline(args: argparse.Namespace):
    rdkafka_settings = {
        "bootstrap.servers": args.bootstrap,
        "security.protocol": "plaintext",
        "auto.offset.reset": "earliest",
    }

    table = pw.io.kafka.read(
        rdkafka_settings,
        topic=args.input_topic,
        format=args.format,
        schema=InputSchema if args.format == "json" else None,
        autocommit_duration_ms=args.autocommit_ms,
        parallel_readers=args.parallel_readers,
        with_metadata=args.with_metadata,
    )

    # P0 直通示例：保持原样
    output_table = table

    pw.io.kafka.write(
        output_table,
        rdkafka_settings,
        topic_name=args.output_topic,
        format="json" if args.format == "json" else "raw",
    )

    return table


def main():
    args = parse_args()
    pw.set_threads(args.threads)
    build_pipeline(args)
    print(
        f"[pathway] start pipeline: input={args.input_topic}, output={args.output_topic}, "
        f"format={args.format}, autocommit_ms={args.autocommit_ms}, parallel_readers={args.parallel_readers}, threads={args.threads}"
    )
    pw.run()


if __name__ == "__main__":
    main()

