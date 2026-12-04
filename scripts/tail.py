"""Read N messages with a throwaway consumer group; prove each account lives in ONE partition."""
import argparse
import collections
import json

from confluent_kafka import Consumer

ap = argparse.ArgumentParser()
ap.add_argument("--topic", default="transactions")
ap.add_argument("--bootstrap", default="localhost:29092,localhost:39092,localhost:49092")
ap.add_argument("--n", type=int, default=20)
ap.add_argument("--group", default="debug-tail")
a = ap.parse_args()

c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": a.group,
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe([a.topic])
per_part = collections.Counter()
key_parts = collections.defaultdict(set)
shown = seen = 0
while seen < a.n:
    m = c.poll(5.0)
    if m is None:
        print("no more messages within 5 s")
        break
    if m.error():
        print("error:", m.error())
        continue
    seen += 1
    per_part[m.partition()] += 1
    key_parts[m.key()].add(m.partition())
    if shown < 5:
        shown += 1
        print(m.partition(), m.offset(), m.key(), dict(m.headers() or []), json.loads(m.value())["type"])
c.close()
multi = {k: p for k, p in key_parts.items() if len(p) > 1}
print("read:", seen, "| messages per partition:", dict(sorted(per_part.items())))
print("distinct accounts:", len(key_parts))
print("accounts seen in more than one partition (must be 0):", len(multi))