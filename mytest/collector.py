"""
Collector：消费 Pathway 输出的 Kafka topic，计算吞吐与端到端延迟，并落地结果。

用法示例（在 mytest 目录下）：
  docker compose run --rm collector bash -lc "
    pip install -q kafka-python &&
    python collector.py --bootstrap kafka:9092 --topic output_topic --duration 120
  "

输出：
  metrics_summary.json   # 汇总指标
  latency_ms.csv         # 每条消息的 seq,latency_ms（如量太大可按 --max-samples 抽样）
"""

from __future__ import annotations

import argparse
import json
import math
import time
from collections import defaultdict
from typing import List

from kafka import KafkaConsumer


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Kafka collector for throughput/latency")
    parser.add_argument("--bootstrap", default="kafka:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="output_topic", help="消费的 topic")
    parser.add_argument("--group", default="collector-group", help="Consumer group id")
    parser.add_argument("--duration", type=int, default=120, help="统计时长（秒），不含尾部 drain 缓冲")
    parser.add_argument("--drain-sec", type=int, default=10, help="停止后再等待的秒数，确保尾部消费完成")
    parser.add_argument("--max-samples", type=int, default=200000, help="最大保存的样本数，超出会按比例抽样")
    return parser.parse_args()


def percentile(values: List[float], pct: float) -> float:
    if not values:
        return math.nan
    k = (len(values) - 1) * pct
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return values[int(k)]
    d0 = values[int(f)] * (c - k)
    d1 = values[int(c)] * (k - f)
    return d0 + d1


def run():
    args = parse_args()
    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap.split(","),
        group_id=args.group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=1000,
    )

    start = time.time()
    deadline = start + args.duration
    latencies_ms: List[float] = []
    seq_seen = set()
    duplicates = 0
    per_sec_count = defaultdict(int)

    print(f"[collector] start consume topic={args.topic} from {args.bootstrap} duration={args.duration}s")
    while True:
        now = time.time()
        if now > deadline:
            break
        poll = consumer.poll(timeout_ms=500, max_records=500)
        for _tp, records in poll.items():
            for rec in records:
                recv_ts_ns = time.time_ns()
                msg = json.loads(rec.value.decode("utf-8"))
                seq = msg.get("seq")
                send_ts_ns = msg.get("send_ts_ns")
                if seq in seq_seen:
                    duplicates += 1
                else:
                    seq_seen.add(seq)
                if send_ts_ns is None:
                    continue
                latency_ms = (recv_ts_ns - int(send_ts_ns)) / 1e6
                if len(latencies_ms) < args.max_samples:
                    latencies_ms.append(latency_ms)
                per_sec_bucket = int((recv_ts_ns / 1e9) - start)
                per_sec_count[per_sec_bucket] += 1

    # drain
    end_time = time.time()
    drain_deadline = end_time + args.drain_sec
    while time.time() < drain_deadline:
        poll = consumer.poll(timeout_ms=500, max_records=500)
        if not poll:
            break

    consumer.close()

    latencies_ms.sort()
    duration = max(1e-6, end_time - start)
    total = len(seq_seen)
    throughput = total / duration
    summary = {
        "messages": total,
        "duplicates": duplicates,
        "duration_s": duration,
        "throughput_msg_per_s": throughput,
        "latency_ms_p50": percentile(latencies_ms, 0.5),
        "latency_ms_p90": percentile(latencies_ms, 0.9),
        "latency_ms_p95": percentile(latencies_ms, 0.95),
        "latency_ms_p99": percentile(latencies_ms, 0.99),
        "latency_ms_p999": percentile(latencies_ms, 0.999),
        "latency_ms_max": max(latencies_ms) if latencies_ms else math.nan,
    }

    with open("metrics_summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)

    with open("latency_ms.csv", "w", encoding="utf-8") as f:
        f.write("seq,latency_ms\n")
        for seq, lat in zip(seq_seen, latencies_ms):
            f.write(f"{seq},{lat:.3f}\n")

    print("[collector] summary:", json.dumps(summary, ensure_ascii=False, indent=2))
    print("[collector] saved metrics_summary.json & latency_ms.csv")


if __name__ == "__main__":
    run()

