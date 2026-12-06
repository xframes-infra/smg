"""Manage a dedicated Genesis video worker through the SMG Admin API."""

import argparse
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--admin-url", required=True)
    parser.add_argument("--admin-token-file", required=True, type=Path, help="Raw operator key")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list")
    add = commands.add_parser("add")
    add.add_argument("--url", required=True)
    add.add_argument("--token-file", required=True, type=Path)
    add.add_argument("--resolution", choices=("480p", "720p"), required=True)
    add.add_argument("--api", choices=("realtime", "offline", "openai"), default="realtime")
    add.add_argument("--name", required=True)
    commands.add_parser("remove").add_argument("worker_id")
    args = parser.parse_args()
    url = args.admin_url.rstrip("/") + "/workers"
    headers = {"Authorization": "Bearer " + args.admin_token_file.read_text().strip()}
    body = None
    if args.command == "add":
        method = "POST"
        headers["Content-Type"] = "application/json"
        body = json.dumps(
            dict(
                url=args.url,
                runtime_type="external",
                connection_mode="http",
                api_key=args.token_file.read_text().strip(),
                labels={
                    "video.api": args.api,
                    "video.resolution": args.resolution,
                    "video.backend_id": args.name,
                },
            )
        ).encode()
    elif args.command == "remove":
        method = "DELETE"
        url += "/" + quote(args.worker_id, safe="")
    else:
        method = "GET"
    try:
        with urlopen(
            Request(url, data=body, headers=headers, method=method), timeout=15
        ) as response:
            result = json.load(response)
    except HTTPError as e:
        parser.exit(1, f"SMG {method} {e.code} {e.reason}\n")
    if args.command == "list":
        print(
            json.dumps([{k: w.get(k) for k in ("id", "url", "status")} for w in result["workers"]])
        )
    else:
        print(
            json.dumps({k: result[k] for k in ("id", "worker_id", "status", "url") if k in result})
        )


if __name__ == "__main__":
    main()
