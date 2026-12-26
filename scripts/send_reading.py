#!/usr/bin/env python3
"""Simple CLI helper to send a single sensor reading to AirWatch."""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request


def main() -> int:
    parser = argparse.ArgumentParser(description="Send a sensor reading to AirWatch.")
    parser.add_argument("--url", default="http://localhost:8000", help="Server base URL")
    parser.add_argument("--station", default="lab-north", help="Station ID")
    parser.add_argument(
        "--metric",
        required=True,
        choices=["temperature", "humidity", "pm25", "co2"],
        help="Metric name",
    )
    parser.add_argument("--value", required=True, type=float, help="Measured value")
    args = parser.parse_args()

    payload = json.dumps(
        {"station_id": args.station, "metric": args.metric, "value": args.value}
    ).encode("utf-8")
    req = urllib.request.Request(
        f"{args.url.rstrip('/')}/api/readings",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            print(resp.read().decode("utf-8"))
            return 0
    except urllib.error.HTTPError as exc:
        print(f"HTTP {exc.code}: {exc.read().decode('utf-8')}", file=sys.stderr)
        return 1
    except urllib.error.URLError as exc:
        print(f"Connection failed: {exc.reason}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
