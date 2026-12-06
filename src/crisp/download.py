"""Download TLC monthly trip files to the local raw folder.

    python -m crisp.download --config configs/local.yaml
    python -m crisp.download --config configs/local.yaml --services yellow --set months=[2024-03]

Files that are already complete are skipped, so the command can be re-run safely.
On AWS the same job is done by a Lambda function that writes to S3 (Phase 4).
"""

from __future__ import annotations

import os
import sys
import time

import requests

from crisp.config import base_parser, load_config
from crisp.schema import SERVICES, TLC_BASE_URL
from crisp.storage import is_remote, raw_path, tlc_file_name

CHUNK = 8 * 1024 * 1024
HEADERS = {"User-Agent": "crisp-course-project-downloader"}


def tlc_url(service: str, month: str) -> str:
    return f"{TLC_BASE_URL}/{tlc_file_name(service, month)}"


def download(url: str, dest: str, session: requests.Session) -> str:
    """Download url to dest. Returns 'skipped', 'downloaded' or 'missing'."""
    head = session.head(url, headers=HEADERS, allow_redirects=True, timeout=30)
    if head.status_code in (403, 404):
        return "missing"  # TLC has not published this month (or never will)
    head.raise_for_status()
    expected = int(head.headers.get("Content-Length", 0))

    if os.path.exists(dest) and expected and os.path.getsize(dest) == expected:
        return "skipped"

    os.makedirs(os.path.dirname(dest), exist_ok=True)
    partial = dest + ".part"
    start = time.time()
    with session.get(url, headers=HEADERS, stream=True, timeout=60) as response:
        response.raise_for_status()
        done = 0
        with open(partial, "wb") as f:
            for chunk in response.iter_content(CHUNK):
                f.write(chunk)
                done += len(chunk)
                if expected:
                    print(f"\r  {done / 1e6:7.1f} / {expected / 1e6:.1f} MB", end="", flush=True)
    print(f"  ({time.time() - start:.0f}s)")
    if expected and os.path.getsize(partial) != expected:
        os.remove(partial)
        raise IOError(f"incomplete download of {url}")
    os.replace(partial, dest)  # only complete files ever get the real name
    return "downloaded"


def main(argv=None) -> int:
    parser = base_parser("Download TLC monthly trip files.")
    parser.add_argument("--services", nargs="+", choices=SERVICES, help="default: services in the config")
    args = parser.parse_args(argv)
    cfg = load_config(args.config, args.set)

    if is_remote(cfg["paths"]["raw"]):
        print("This downloads to a local folder. On AWS the ingestion Lambda fills S3 (Phase 4).")
        return 1

    services = args.services or cfg["services"]
    missing = []
    with requests.Session() as session:
        for service in services:
            for month in cfg["months"]:
                dest = raw_path(cfg, service, month)
                print(f"{service} {month} -> {dest}")
                status = download(tlc_url(service, month), dest, session)
                print(f"  {status}")
                if status == "missing":
                    missing.append(f"{service} {month}")
    if missing:
        print("Not published by TLC: " + ", ".join(missing))
    return 0


if __name__ == "__main__":
    sys.exit(main())
