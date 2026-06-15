#!/usr/bin/env python3
import json
import sys
from pathlib import Path
from urllib.parse import unquote_plus

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import common
from common import build_label, build_s3_load_sql, parse_app_config


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: print_sql_from_event.py <s3-event.json> <secret.json>", file=sys.stderr)
        return 2

    event = json.loads(Path(sys.argv[1]).read_text())
    secret = Path(sys.argv[2]).read_text()

    config = parse_app_config(secret)

    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])
        etag = record["s3"]["object"].get("eTag", "")
        label = build_label(bucket, key, etag)
        print(build_s3_load_sql(config, bucket, key, label))

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
