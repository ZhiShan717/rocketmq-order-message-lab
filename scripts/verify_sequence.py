#!/usr/bin/env python3
"""Verify actual arrival order, queue identity and offsets for three orders."""
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import Request, urlopen

BASE = os.getenv("APP_URL", "http://127.0.0.1:18081")
RUN_ID = os.getenv("LAB_RUN_ID", str(int(time.time())))


def request(path, method="GET"):
    with urlopen(Request(BASE + path, method=method), timeout=20) as response:
        return json.load(response)


def main():
    order_ids = ["SEQ-" + RUN_ID + "-" + suffix for suffix in ("A", "B", "C")]
    print("TASK 2  REAL ROCKETMQ ORDERLY CONSUMPTION", flush=True)
    print("Producer hashKey=orderId; Consumer consumeMode=ORDERLY", flush=True)
    print("Sending 3 orders concurrently; each sends CREATE -> PAY -> SHIP", flush=True)
    with ThreadPoolExecutor(max_workers=3) as pool:
        sent = list(pool.map(lambda key: request("/api/sequence/" + key + "/demo", "POST"), order_ids))
    for key, sends in zip(order_ids, sent):
        queues = {item["queueId"] for item in sends}
        assert len(queues) == 1, sends
        print("SEND orderId={} queueId={} seq=1,2,3".format(key, next(iter(queues))), flush=True)
    deadline = time.monotonic() + 90
    snapshots = {}
    while time.monotonic() < deadline:
        snapshots = {key: request("/api/sequence/" + key) for key in order_ids}
        if all(item["complete"] for item in snapshots.values()):
            break
        time.sleep(0.25)
    for key in order_ids:
        snapshot = snapshots[key]
        assert snapshot["complete"], snapshot
        deliveries = snapshot["received"]  # Original append order; never sorted.
        assert [item["seq"] for item in deliveries] == [1, 2, 3], snapshot
        assert [item["event"] for item in deliveries] == ["CREATE", "PAY", "SHIP"], snapshot
        assert len({item["queueId"] for item in deliveries}) == 1, snapshot
        offsets = [item["queueOffset"] for item in deliveries]
        assert all(left < right for left, right in zip(offsets, offsets[1:])), snapshot
        for item in deliveries:
            print("RECV {} seq={} {:6} queueId={} offset={}".format(
                key, item["seq"], item["event"], item["queueId"], item["queueOffset"]), flush=True)
    print("PASS all 3 orders: CREATE -> PAY -> SHIP in actual arrival order", flush=True)
    print("PASS each order stays on one queue with increasing offsets", flush=True)
    if len(sys.argv) > 1:
        Path(sys.argv[1]).write_text(json.dumps({"runId": RUN_ID, "sent": sent,
                                              "snapshots": snapshots}, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
