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


def build_signed_event(
    secret: str = SECRET,
    event_id: str | None = None,
    seq: int = 1,
    bad_signature: bool = False,
) -> tuple[str, bytes, dict[str, str]]:
    eid = event_id if event_id is not None else f"evt_{uuid.uuid4().hex}"
    body = json.dumps({"event": "payment.captured", "id": eid, "seq": seq}).encode("utf-8")
    if bad_signature:
        signature = "bad_signature"
    else:
        signature = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    headers = {
        "Content-Type": "application/json",
        "X-Razorpay-Signature": signature,
        "x-razorpay-event-id": eid,
    }
    return eid, body, headers


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--id", dest="event_id", default=None)
    parser.add_argument("--bad-signature", action="store_true")
    args = parser.parse_args()

    target = f"{args.url.rstrip('/')}/webhooks/1"

    for i in range(args.count):
        _, body, headers = build_signed_event(
            secret=SECRET,
            event_id=args.event_id,
            seq=i + 1,
            bad_signature=args.bad_signature,
        )

        req = urllib.request.Request(
            target,
            data=body,
            method="POST",
            headers=headers,
        )
        try:
            with urllib.request.urlopen(req) as resp:
                print(resp.status)
        except urllib.error.HTTPError as err:
            print(err.code)


if __name__ == "__main__":
    main()
