import argparse
import concurrent.futures
import json
import time
import urllib.parse
import urllib.request
import uuid


def request(base, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as response:
        raw = response.read()
        return json.loads(raw) if raw else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario", choices=["normal", "replay", "interrupt", "concurrent", "burst"])
    parser.add_argument("--base", default="http://127.0.0.1:8080")
    parser.add_argument("--count", type=int, default=12)
    parser.add_argument("--settle", type=float, default=4)
    args = parser.parse_args()
    if args.count < 1 or args.settle < 0:
        parser.error("count must be positive and settle nonnegative")
    base = args.base
    count = args.count if args.scenario == "burst" else 1
    events = []
    for _ in range(count):
        order = request(base, "/orders", {"amount": 49.99, "currency": "INR"})
        events.append({"eventId": str(uuid.uuid4()), "paymentId": str(uuid.uuid4()),
                       "orderId": order["id"], "amount": 49.99, "currency": "INR"})
    event = events[0]
    if args.scenario == "interrupt":
        request(base, "/lab/interrupt/" + event["eventId"], {})
    before = time.monotonic()
    if args.scenario == "replay":
        for _ in range(args.count):
            request(base, "/payments/requests", event)
    elif args.scenario == "concurrent":
        def send(i):
            request(base, "/lab/replay?" + urllib.parse.urlencode({"key": "source-" + str(i)}), event)
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(send, range(args.count)))
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(lambda e: request(base, "/payments/requests", e), events))
    publish_seconds = time.monotonic() - before
    time.sleep(args.settle)
    transactions = [request(base, "/payments/orders/" + e["orderId"]) for e in events]
    report = {"scenario": args.scenario, "events": events, "publish_seconds": publish_seconds,
              "observation_delay_seconds": args.settle, "transaction_counts": [len(t) for t in transactions],
              "transactions": transactions}
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
