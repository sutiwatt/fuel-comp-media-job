#!/usr/bin/env python3
"""
Production Cloud Run Job:
1. Query recent fuel_compensation_requests via mongodbapi (GET /api/fuel-compensation).
2. Filter items within MAX_AGE_DAYS that still have unarchived LINE media.
3. Trigger mongodbapi batch backup (POST /api/fuel-compensation/backup-media),
   which downloads from LINE, uploads to S3 via presign-api (single PUT or multipart),
   and updates MongoDB.
"""

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if k and v and k not in os.environ:
            os.environ[k] = v


def api_request(base_url: str, path: str, api_key: str, method: str = "GET", payload: dict | None = None) -> dict:
    url = f"{base_url.rstrip('/')}{path}"
    headers = {"X-API-Key": api_key, "Accept": "application/json"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=120) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main() -> int:
    load_env_file(Path(__file__).resolve().parent / "sync_fuel_comp_media.env")

    base_url = os.environ.get("MONGODB_API_BASE_URL").strip()
    api_key = os.environ.get("MONGODB_API_KEY", "").strip()
    max_age_days = int(os.environ.get("MAX_AGE_DAYS", "5"))
    batch_size = min(50, max(1, int(os.environ.get("BATCH_SIZE", "50"))))

    if not api_key:
        print("ERROR: MONGODB_API_KEY is empty")
        return 1

    cutoff = datetime.now(timezone.utc) - timedelta(days=max_age_days)
    date_from = cutoff.strftime("%Y-%m-%d")

    # 1. Fetch recent fuel compensation requests via mongodbapi
    by_date: dict[str, list[dict]] = {}
    page = 1
    while True:
        qs = urllib.parse.urlencode({"date_from": date_from, "page": page, "limit": 100})
        res = api_request(base_url, f"/v1/fuel-compensations?{qs}", api_key)
        items = res.get("items") or []
        if not items:
            break
        for item in items:
            has_media = bool(item.get("image_message_ids") or item.get("video_message_ids") or item.get("attachments"))
            already_archived = bool(item.get("media_archived"))
            doc_id = item.get("_id") or item.get("id")
            if has_media and not already_archived and doc_id:
                sent_date = str(item.get("created_at") or item.get("request_date") or "unknown")[:10]
                by_date.setdefault(sent_date, []).append({
                    "id": str(doc_id),
                    "images": len(item.get("image_message_ids") or []),
                    "videos": len(item.get("video_message_ids") or []),
                })
        if len(items) < 100:
            break
        page += 1

    total_items = sum(len(v) for v in by_date.values())
    print(f"Found {total_items} items needing S3 media backup (since {date_from})", flush=True)
    if not total_items:
        return 0

    # 2. Trigger batch backup via mongodbapi -> presign-api -> S3 (grouped by sent date)
    total_uploaded = 0
    total_skipped = 0
    total_failed = 0

    for sent_date in sorted(by_date.keys()):
        rows = by_date[sent_date]
        img_cnt = sum(r["images"] for r in rows)
        vid_cnt = sum(r["videos"] for r in rows)
        ids = [r["id"] for r in rows]

        d_up = d_skip = d_fail = 0
        for i in range(0, len(ids), batch_size):
            batch = ids[i : i + batch_size]
            out = api_request(base_url, "/v1/fuel-compensations/backup-media", api_key, method="POST", payload={"ids": batch})
            d_up += int(out.get("uploaded_files") or 0)
            d_skip += int(out.get("skipped_files") or 0)
            d_fail += int(out.get("failed_files") or 0)

        total_uploaded += d_up
        total_skipped += d_skip
        total_failed += d_fail
        print(
            f"[{sent_date}] items={len(rows)}, images={img_cnt}, videos={vid_cnt} -> "
            f"uploaded={d_up}, skipped={d_skip}, failed={d_fail}",
            flush=True,
        )

    print(f"Done: uploaded={total_uploaded}, skipped={total_skipped}, failed={total_failed}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
