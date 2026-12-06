"""Manage Omni worker registrations through the SMG admin listener."""

import argparse
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

ROLES = ("gateway", "timeline", "action", "reply", "classifier", "brain")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--admin-url", required=True)
    parser.add_argument("--admin-token-file", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list")
    add = commands.add_parser("add")
    add.add_argument("--role", choices=ROLES, required=True)
    add.add_argument("--url", required=True)
    add.add_argument("--model")
    add.add_argument("--capacity", type=int)
    add.add_argument("--token-file", type=Path)
    commands.add_parser("remove").add_argument("worker_id")
    args = parser.parse_args()
    url = args.admin_url.rstrip("/") + "/workers"
    headers = {"Authorization": "Bearer " + args.admin_token_file.read_text().strip()}
    body = None
    if args.command == "add":
        labels = {"omni.role": args.role}
        if args.model:
            labels["omni.model"] = args.model
        if args.capacity is not None:
            if args.capacity < 1:
                parser.error("--capacity must be positive")
            labels["omni.max_concurrency"] = str(args.capacity)
        config = {
            "url": args.url.rstrip("/"),
            "runtime_type": "external",
            "connection_mode": "http",
            "labels": labels,
        }
        if args.token_file:
            config["api_key"] = args.token_file.read_text().strip()
        method = "POST"
        headers["Content-Type"] = "application/json"
        body = json.dumps(config).encode()
    elif args.command == "remove":
        method = "DELETE"
        url += "/" + quote(args.worker_id, safe="")
    else:
        method = "GET"
    try:
        with urlopen(Request(url, data=body, headers=headers, method=method), timeout=15) as r:
            result = json.load(r)
    except HTTPError as exc:
        parser.exit(1, f"SMG {method} {exc.code} {exc.reason}\n")
    if args.command == "list":
        result = [
            {k: w.get(k) for k in ("id", "url", "status", "labels")}
            for w in result["workers"]
            if "omni.role" in (w.get("labels") or {})
        ]
    else:
        result = {k: result[k] for k in ("worker_id", "id", "url", "status") if k in result}
    print(json.dumps(result))


if __name__ == "__main__":
    main()
