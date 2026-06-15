#!/usr/bin/env python3
import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

def main() -> int:
    parser = argparse.ArgumentParser(description="Check Doris S3 Load task status from recorded task rows.")
    parser.add_argument("--provider", choices=("aws", "aliyun", "gcp"), default=os.environ.get("CLOUD_PROVIDER", "aws"))
    parser.add_argument("--secret-id", help="Secrets Manager secret name.")
    parser.add_argument("--task-table", help="Task table name. AWS uses DynamoDB; Aliyun uses Tablestore.")
    parser.add_argument("--batch-size", type=int, default=50, help="Maximum tasks to check in one run.")
    parser.add_argument(
        "--allow-boto3-secret-fallback",
        action="store_true",
        help="Use boto3 to read Secrets Manager outside Lambda Extension.",
    )
    args = parser.parse_args()

    os.environ["CLOUD_PROVIDER"] = args.provider
    if args.secret_id:
        os.environ["SECRET_ID"] = args.secret_id
    if args.task_table:
        os.environ["LOAD_TASK_TABLE"] = args.task_table
    os.environ["CHECK_BATCH_SIZE"] = str(args.batch_size)
    if args.allow_boto3_secret_fallback:
        os.environ["ALLOW_BOTO3_SECRET_FALLBACK"] = "true"

    missing = [name for name in ("SECRET_ID", "LOAD_TASK_TABLE") if not os.environ.get(name)]
    if missing:
        print(f"missing required environment variables: {', '.join(missing)}", file=sys.stderr)
        return 2

    if args.provider == "aliyun":
        from providers.aliyun.status_checker import check_due_tasks
    elif args.provider == "gcp":
        from providers.gcp.status_checker import check_due_tasks
    else:
        from status_checker import check_due_tasks

    result = check_due_tasks(batch_size=args.batch_size)
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
