"""
Downloads the five Chicago Open Data Portal datasets to data/raw/.

Uses SODA API CSV endpoints with pagination.
Re-runnable; skips files that already meet the minimum row count unless --force.
"""

import argparse
import csv
import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")

DATASETS = {
    "crimes": {
        "endpoint": "https://data.cityofchicago.org/resource/ijzp-q8t2.csv",
        "min_rows": 50000,
        "filename": "crimes.csv",
        "params": {"$where": "year>=2022", "$order": "date DESC"},
        "paginate": True,
    },
    "arrests": {
        "endpoint": "https://data.cityofchicago.org/resource/dpt3-jri9.csv",
        "min_rows": 10000,
        "filename": "arrests.csv",
        "params": {"$order": "arrest_date DESC"},
        "paginate": True,
    },
    "violence": {
        "endpoint": "https://data.cityofchicago.org/resource/gumc-mgzr.csv",
        "min_rows": 10000,
        "filename": "violence.csv",
        "params": {"$order": "date DESC"},
        "paginate": True,
    },
    "sex_offenders": {
        "endpoint": "https://data.cityofchicago.org/resource/vc9r-bqvy.csv",
        "min_rows": 5000,
        "filename": "sex_offenders.csv",
        "params": {"$order": ":id"},
        "paginate": True,
    },
    "police_stations": {
        "endpoint": "https://data.cityofchicago.org/resource/z8bn-74gv.csv",
        "min_rows": 20,
        "filename": "police_stations.csv",
        "params": {},
        "paginate": False,
    },
}

PAGE_SIZE = 50000
MAX_RETRIES = 5
USER_AGENT = "crime-analytics-downloader/1.0"


def count_rows_in_file(path: str) -> int:
    """Count data rows (excluding header) in a CSV file."""
    try:
        with open(path, "r", encoding="utf-8-sig") as f:
            total = sum(1 for _ in f)
        return max(0, total - 1)  # subtract header
    except FileNotFoundError:
        return 0


def build_url(endpoint: str, params: dict, limit: int, offset: int, app_token: str | None) -> str:
    full_params = dict(params)
    full_params["$limit"] = str(limit)
    full_params["$offset"] = str(offset)
    if app_token:
        full_params["$$app_token"] = app_token
    return endpoint + "?" + urllib.parse.urlencode(full_params)


def fetch_with_retry(url: str, retries: int = MAX_RETRIES) -> bytes:
    """Fetch URL bytes with exponential backoff on failure."""
    delay = 1
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    last_exc = None
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                return resp.read()
        except (urllib.error.URLError, urllib.error.HTTPError) as exc:
            last_exc = exc
            if attempt < retries:
                print(f"  [retry {attempt+1}/{retries}] {exc} — waiting {delay}s...")
                time.sleep(delay)
                delay = min(delay * 2, 30)
            else:
                raise RuntimeError(f"Failed after {retries} retries: {exc}") from exc
    raise RuntimeError(f"Unreachable: {last_exc}")


def download_dataset(
    name: str,
    cfg: dict,
    target_rows: int,
    app_token: str | None,
    force: bool,
    manifest: dict,
) -> None:
    out_path = os.path.join(RAW_DIR, cfg["filename"])
    partial_path = out_path + ".partial"

    # Skip if already meets minimum
    if not force and os.path.exists(out_path):
        existing = count_rows_in_file(out_path)
        if existing >= cfg["min_rows"]:
            size_mb = os.path.getsize(out_path) / 1_048_576
            print(f"[{name}] already exists with {existing:,} rows ({size_mb:.2f} MB) — skipping (use --force to re-download)")
            manifest[name] = {
                "filename": cfg["filename"],
                "rows": existing,
                "size_mb": round(size_mb, 3),
                "endpoint": cfg["endpoint"],
                "filter": cfg["params"].get("$where", "none"),
                "downloaded_at": "cached",
            }
            return

    print(f"[{name}] starting download (target: {target_rows:,} rows)...")
    os.makedirs(RAW_DIR, exist_ok=True)

    total_rows = 0
    header_written = False
    endpoint = cfg["endpoint"]
    params = dict(cfg["params"])
    start_time = time.time()
    used_fallback_filter = False

    with open(partial_path, "w", encoding="utf-8", newline="") as out_f:
        if not cfg["paginate"]:
            # Single request (police stations)
            url = build_url(endpoint, params, PAGE_SIZE, 0, app_token)
            raw = fetch_with_retry(url)
            text = raw.decode("utf-8-sig")
            lines = text.splitlines(keepends=True)
            out_f.writelines(lines)
            total_rows = max(0, len(lines) - 1)
            print(f"[{name}] downloaded {total_rows:,} rows")
        else:
            offset = 0
            while total_rows < target_rows:
                url = build_url(endpoint, params, PAGE_SIZE, offset, app_token)
                raw = fetch_with_retry(url)
                text = raw.decode("utf-8-sig")
                lines = text.splitlines(keepends=True)

                if not lines:
                    print(f"[{name}] empty response at offset {offset} — end of dataset")
                    break

                if not header_written:
                    out_f.writelines(lines)
                    header_written = True
                    page_rows = max(0, len(lines) - 1)
                else:
                    # Skip header line on subsequent pages
                    data_lines = lines[1:] if len(lines) > 1 else []
                    out_f.writelines(data_lines)
                    page_rows = len(data_lines)

                total_rows += page_rows
                offset += PAGE_SIZE
                elapsed = time.time() - start_time
                print(f"[{name}] downloaded {total_rows:,}/{target_rows:,} rows (offset={offset}, {elapsed:.1f}s elapsed)")

                if page_rows < PAGE_SIZE:
                    print(f"[{name}] server returned {page_rows} rows (< page size {PAGE_SIZE}) — end of dataset")
                    break

                # Brief pause to avoid rate-limiting unauthenticated calls
                if not app_token:
                    time.sleep(0.5)

    # Check if we need to broaden the filter (e.g. crime year filter too restrictive)
    if total_rows < cfg["min_rows"] and "$where" in params and not used_fallback_filter:
        print(f"[{name}] WARNING: only {total_rows:,} rows with filter '{params['$where']}' (min={cfg['min_rows']:,})")
        print(f"[{name}] Retrying without year filter...")
        params_fallback = {k: v for k, v in params.items() if k != "$where"}
        offset = 0
        total_rows = 0
        header_written = False
        used_fallback_filter = True

        with open(partial_path, "w", encoding="utf-8", newline="") as out_f:
            while total_rows < target_rows:
                url = build_url(endpoint, params_fallback, PAGE_SIZE, offset, app_token)
                raw = fetch_with_retry(url)
                text = raw.decode("utf-8-sig")
                lines = text.splitlines(keepends=True)

                if not lines:
                    break

                if not header_written:
                    out_f.writelines(lines)
                    header_written = True
                    page_rows = max(0, len(lines) - 1)
                else:
                    data_lines = lines[1:] if len(lines) > 1 else []
                    out_f.writelines(data_lines)
                    page_rows = len(data_lines)

                total_rows += page_rows
                offset += PAGE_SIZE
                elapsed = time.time() - start_time
                print(f"[{name}] (fallback) downloaded {total_rows:,}/{target_rows:,} rows (offset={offset}, {elapsed:.1f}s elapsed)")

                if page_rows < PAGE_SIZE:
                    print(f"[{name}] (fallback) end of dataset at {total_rows:,} rows")
                    break

                if not app_token:
                    time.sleep(0.5)

        if total_rows < cfg["min_rows"]:
            print(f"[{name}] WARNING: only {total_rows:,} rows available (below minimum {cfg['min_rows']:,}) — this is the full dataset")

    # Atomic rename
    os.replace(partial_path, out_path)
    size_mb = os.path.getsize(out_path) / 1_048_576
    elapsed = time.time() - start_time
    print(f"[{name}] complete: {total_rows:,} rows, {size_mb:.2f} MB ({elapsed:.1f}s)")

    filter_used = params.get("$where", "none") if not used_fallback_filter else "none (fallback: year filter dropped)"
    manifest[name] = {
        "filename": cfg["filename"],
        "rows": total_rows,
        "size_mb": round(size_mb, 3),
        "endpoint": cfg["endpoint"],
        "filter": filter_used,
        "downloaded_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def write_manifest(manifest: dict) -> None:
    manifest_path = os.path.join(RAW_DIR, "MANIFEST.txt")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    total_bytes = sum(
        os.path.getsize(os.path.join(RAW_DIR, v["filename"]))
        for v in manifest.values()
        if os.path.exists(os.path.join(RAW_DIR, v["filename"]))
    )

    lines = [
        "Chicago Open Data Portal — Dataset Manifest",
        f"Generated: {now}",
        f"Total size: {total_bytes / 1_048_576:.2f} MB",
        "=" * 70,
        "",
    ]
    for name, info in manifest.items():
        lines += [
            f"Dataset   : {name}",
            f"Filename  : {info['filename']}",
            f"Rows      : {info['rows']:,}",
            f"Size      : {info['size_mb']} MB",
            f"Endpoint  : {info['endpoint']}",
            f"Filter    : {info['filter']}",
            f"Downloaded: {info['downloaded_at']}",
            "",
        ]

    with open(manifest_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print(f"\nManifest written to {manifest_path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Download Chicago Open Data Portal datasets")
    parser.add_argument("--force", action="store_true", help="Re-download even if file exists")
    parser.add_argument("--crimes-rows", type=int, default=100000)
    parser.add_argument("--arrests-rows", type=int, default=30000)
    parser.add_argument("--violence-rows", type=int, default=15000)
    parser.add_argument("--offenders-rows", type=int, default=10000)
    parser.add_argument("--app-token", type=str, default=None, help="Socrata app token")
    args = parser.parse_args()

    row_targets = {
        "crimes": args.crimes_rows,
        "arrests": args.arrests_rows,
        "violence": args.violence_rows,
        "sex_offenders": args.offenders_rows,
        "police_stations": 100,  # small dataset, take all
    }

    os.makedirs(RAW_DIR, exist_ok=True)
    manifest: dict = {}
    total_start = time.time()

    for name, cfg in DATASETS.items():
        print()
        try:
            download_dataset(
                name=name,
                cfg=cfg,
                target_rows=row_targets[name],
                app_token=args.app_token,
                force=args.force,
                manifest=manifest,
            )
        except Exception as exc:
            print(f"[{name}] ERROR: {exc}")
            # Clean up partial file on error
            partial = os.path.join(RAW_DIR, cfg["filename"] + ".partial")
            if os.path.exists(partial):
                os.remove(partial)

    write_manifest(manifest)

    total_elapsed = time.time() - total_start
    total_bytes = sum(
        os.path.getsize(os.path.join(RAW_DIR, v["filename"]))
        for v in manifest.values()
        if os.path.exists(os.path.join(RAW_DIR, v["filename"]))
    )

    print("\n" + "=" * 70)
    print("DOWNLOAD SUMMARY")
    print("=" * 70)
    print(f"{'Dataset':<20} {'Rows':>10} {'Size (MB)':>12} {'Status':<10}")
    print("-" * 70)
    for name, info in manifest.items():
        status = "OK" if info["rows"] >= DATASETS[name]["min_rows"] else "BELOW MIN"
        print(f"{name:<20} {info['rows']:>10,} {info['size_mb']:>12.2f} {status:<10}")
    print("-" * 70)
    print(f"{'TOTAL':<20} {sum(v['rows'] for v in manifest.values()):>10,} {total_bytes/1_048_576:>12.2f}")
    print(f"\nCompleted in {total_elapsed:.1f}s")


if __name__ == "__main__":
    main()
