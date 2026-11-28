#!/usr/bin/env python3
"""Run two real 30-second delayed-message scenarios against the running app."""
import json
import os
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

BASE = os.getenv("APP_URL", "http://127.0.0.1:18081")
RUN_ID = os.getenv("LAB_RUN_ID", str(int(time.time())))


def request(path, method="GET", optional=False):
    try:
        with urlopen(Request(BASE + path, method=method), timeout=15) as response:
            return json.load(response)
    except HTTPError as error:
        if optional and error.code == 404:
            return None
        raise


def main():
    unpaid, paid = "U-" + RUN_ID, "P-" + RUN_ID
    print("TASK 1  REAL ROCKETMQ DELAYED CANCELLATION", flush=True)
    print("delayLevel=4 (30 seconds); two independent H2 orders", flush=True)
    for order_id in (unpaid, paid):
        created = request("/api/orders/" + order_id, "POST")
        assert created["status"] == "UNPAID", created
        print("CREATE orderId=" + order_id + " status=UNPAID", flush=True)
    payment = request("/api/orders/" + paid + "/pay", "POST")
    assert payment["status"] == "PAID", payment
    print("PAY    orderId=" + paid + " status=PAID", flush=True)
    print("Waiting 10 seconds to check that delivery is delayed...", flush=True)
    time.sleep(10)
    early = {key: request("/api/orders/" + key)["status"] for key in (unpaid, paid)}
    for key in (unpaid, paid):
        assert request("/api/delay/" + key, optional=True) is None, "delivered too early"
        print("AT 10s orderId=" + key + " status=" + early[key] + " receipt=NONE", flush=True)
    assert early == {unpaid: "UNPAID", paid: "PAID"}, early
    print("Waiting for the Broker's real delayed delivery...", flush=True)
    receipts = {}
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline and len(receipts) < 2:
        for key in (unpaid, paid):
            if key not in receipts:
                receipt = request("/api/delay/" + key, optional=True)
                if receipt is not None:
                    receipts[key] = receipt
                    print("RECEIVE orderId={} elapsedMs={} {}->{} cancelled={}".format(
                        key, receipt["elapsedMs"], receipt["before"], receipt["after"],
                        str(receipt["cancelled"]).lower()), flush=True)
        if len(receipts) < 2:
            time.sleep(0.25)
    assert len(receipts) == 2, receipts
    for receipt in receipts.values():
        assert receipt["elapsedMs"] >= 30000, receipt
    assert receipts[unpaid]["cancelled"] is True, receipts
    assert receipts[paid]["cancelled"] is False, receipts
    final = {key: request("/api/orders/" + key)["status"] for key in (unpaid, paid)}
    assert final == {unpaid: "CANCELLED", paid: "PAID"}, final
    print("FINAL unpaid=CANCELLED paid=PAID", flush=True)
    print("PASS real delay >= 30000ms; unpaid cancelled; paid preserved", flush=True)
    result = {"runId": RUN_ID, "early": early, "receipts": receipts, "final": final}
    if len(sys.argv) > 1:
        Path(sys.argv[1]).write_text(json.dumps(result, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
