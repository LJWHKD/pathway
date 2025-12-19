"""
Kafka 造数 Producer（可参数化）

用法示例（在 mytest 目录下）：
  docker compose run --rm producer bash -lc "
    pip install -q kafka-python &&
    python producer.py --bootstrap kafka:9092 --topic input_topic --rate 2000 --duration 120 --msg-size 512
  "

参数：
  --bootstrap           Kafka bootstrap servers（容器内用 kafka:9092，宿主机可用 localhost:29092）
  --topic               写入的 topic，默认 input_topic（自动创建）
  --rate                目标速率 msg/s（0 表示尽快发送，不限速）
  --duration            发送时长（秒）
  --msg-size            payload 体积（字节），用 'x' 填充
  --linger-ms/batch-size/compression 可选调优

消息格式（JSON）：
  {
    "seq": <int>,          # 递增序号
    "send_ts_ns": <int>,   # 发送端时间戳（纳秒），用于端到端延迟
    "payload": "<string>"  # 指定大小的填充串
  }
"""

from __future__ import annotations

import argparse
import json
import time
from typing import Optional

from kafka import KafkaProducer


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Kafka 数据发生器")
    parser.add_argument("--bootstrap", default="kafka:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="input_topic", help="目标 topic 名")
    parser.add_argument("--rate", type=float, default=1000, help="发送速率 msg/s，0 表示不限制")
    parser.add_argument("--duration", type=int, default=60, help="发送时长（秒）")
    parser.add_argument("--msg-size", type=int, default=256, help="payload 字节数")
    parser.add_argument("--linger-ms", type=int, default=5, help="producer linger.ms")
    parser.add_argument("--batch-size", type=int, default=32768, help="producer batch.size（字节）")
    parser.add_argument("--compression", choices=["none", "gzip", "snappy", "lz4", "zstd"], default="none")
    return parser.parse_args()


def build_producer(args: argparse.Namespace) -> KafkaProducer:
    compression: Optional[str] = None if args.compression == "none" else args.compression
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap.split(","),
        linger_ms=args.linger_ms,
        batch_size=args.batch_size,
        compression_type=compression,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    return producer


def run():
    args = parse_args()
    producer = build_producer(args)
    payload = "x" * max(0, args.msg_size)

    seq = 0
    start = time.time()
    end_time = start + args.duration
    interval = 0 if args.rate == 0 else 1.0 / args.rate
    next_send = start

    print(f"[producer] start sending to {args.bootstrap} topic={args.topic} rate={args.rate} msg_size={args.msg_size} bytes")
    sent = 0
    while True:
        now = time.time()
        if now >= end_time:
            break

        if args.rate > 0 and now < next_send:
            time.sleep(max(0, next_send - now))
            continue

        send_ts_ns = time.time_ns()
        msg = {"seq": seq, "send_ts_ns": send_ts_ns, "payload": payload}
        producer.send(args.topic, msg)
        seq += 1
        sent += 1
        if args.rate > 0:
            next_send += interval

    producer.flush()
    duration = max(1e-6, time.time() - start)
    print(f"[producer] done. sent={sent}, avg_rate={sent/duration:.2f} msg/s, duration={duration:.2f}s")


if __name__ == "__main__":
    run()

