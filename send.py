import argparse
import hashlib
import hmac
import json
import os
import urllib.error
import urllib.request
import uuid

DEFAULT_URL = "http://localhost:8000"
SECRET = os.environ.get("SEED_SECRET", "whsec_test")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--id", dest="event_id", default=None)
    parser.add_argument("--bad-signature", action="store_true")
    args = parser.parse_args()

    target = f"{args.url.rstrip('/')}/webhooks/1"

    for i in range(args.count):
        event_id = args.event_id if args.event_id is not None else f"evt_{uuid.uuid4().hex}"
        body = json.dumps({"event": "payment.captured", "id": event_id, "seq": i + 1}).encode("utf-8")
        if args.bad_signature:
            signature = "bad_signature"
        else:
            signature = hmac.new(SECRET.encode("utf-8"), body, hashlib.sha256).hexdigest()

        req = urllib.request.Request(
            target,
            data=body,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "X-Razorpay-Signature": signature,
                "x-razorpay-event-id": event_id,
            },
        )
        try:
            with urllib.request.urlopen(req) as resp:
                print(resp.status)
        except urllib.error.HTTPError as err:
            print(err.code)


if __name__ == "__main__":
    main()
