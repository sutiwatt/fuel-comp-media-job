#!/usr/bin/env python3
"""
Production Cloud Run Job / Cronjob Script:
1. Run fuel compensation pipeline from LINE group events into MongoDB (/fuel-compensation).
2. Download images/videos for recent fuel_compensation_requests from LINE Content API
   before they expire, upload to S3 via presign-api (ImageApiClient: <20MB single PUT,
   >=20MB multipart + set-public-acl-batch), and update MongoDB with permanent S3 URLs.
"""

import os
import sys
import subprocess
import urllib.request
import urllib.error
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


def download_line_bytes(message_id: str, token: str) -> tuple[bytes | None, str, str | None]:
    url = f"https://api-data.line.me/v2/bot/message/{message_id}/content"
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            ctype = resp.headers.get("Content-Type", "application/octet-stream").lower()
            data = resp.read()
            if "png" in ctype:
                ext = "png"
            elif "mp4" in ctype or "video" in ctype:
                ext = "mp4"
            elif "webp" in ctype:
                ext = "webp"
            else:
                ext = "jpg"
            return data, ext, None
    except urllib.error.HTTPError as e:
        return None, "", f"HTTP {e.code}"
    except Exception as e:
        return None, "", str(e)


def main() -> int:
    script_dir = Path(__file__).resolve().parent
    load_env_file(script_dir / "sync_fuel_comp_media.env")

    mongo_api_dir = Path(os.environ.get("MONGODB_API_DIR", "/Users/menatransport_01/Desktop/mongodbapi"))
    load_env_file(mongo_api_dir / ".env")

    token = os.environ.get("LINE_CHANNEL_ACCESS_TOKEN", "").strip()
    pipeline_days = int(os.environ.get("PIPELINE_DAYS", "2"))
    max_age_days = int(os.environ.get("MAX_AGE_DAYS", "5"))
    folder_prefix = os.environ.get("IMAGE_API_LINE_FOLDER", "fuel-compensation").strip() or "fuel-compensation"

    # 1. Run pipeline via mongodbapi venv
    venv_python = mongo_api_dir / ".venv" / "bin" / "python"
    pipeline_script = mongo_api_dir / "scripts" / "pipeline_fuel_compensation_from_groups.py"
    if pipeline_script.exists():
        print(f"[1/2] Running pipeline (--days {pipeline_days})...")
        py_bin = str(venv_python) if venv_python.exists() else sys.executable
        res = subprocess.run(
            [py_bin, str(pipeline_script), "--days", str(pipeline_days), "--no-decision", "--no-ocr"],
            cwd=str(mongo_api_dir),
            env={**os.environ, "PYTHONPATH": str(mongo_api_dir)},
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            print(f"Pipeline error (exit {res.returncode}):\n{res.stderr}")
        else:
            first_line = res.stdout.splitlines()[0] if res.stdout else "OK"
            print(f"Pipeline done: {first_line}")

    # 2. Archive media via presign-api (ImageApiClient)
    if not token:
        print("[2/2] SKIPPED media upload: LINE_CHANNEL_ACCESS_TOKEN is empty")
        return 0

    sys.path.insert(0, str(mongo_api_dir))
    from pymongo import MongoClient
    from app.config import Settings
    from app.services.image_api_client import ImageApiClient

    settings = Settings(_env_file=str(mongo_api_dir / ".env"))
    db = MongoClient(settings.mongo_uri)[settings.mongo_db]
    col = db[settings.mongo_fuel_compensation_collection]
    image_client = ImageApiClient(
        base_url=os.environ.get("IMAGE_API_BASE_URL", settings.image_api_base_url),
        user_id=os.environ.get("IMAGE_API_USER_ID", settings.image_api_user_id),
    )

    cutoff = datetime.now(timezone.utc) - timedelta(days=max_age_days)
    query = {
        "media_archived": {"$ne": True},
        "created_at": {"$gte": cutoff},
        "$or": [
            {"image_message_ids.0": {"$exists": True}},
            {"video_message_ids.0": {"$exists": True}},
        ],
    }
    docs = list(col.find(query, {"_id": 1, "request_no": 1, "image_message_ids": 1, "video_message_ids": 1}))
    print(f"[2/2] Found {len(docs)} fuel_compensation_requests needing S3 archive (last {max_age_days} days)")

    ym = datetime.now(timezone.utc).strftime("%Y-%m")
    folder = f"{folder_prefix}/{ym}"
    ok_files = 0
    fail_files = 0

    for doc in docs:
        msg_ids = list(doc.get("image_message_ids") or []) + list(doc.get("video_message_ids") or [])
        upload_items = []
        id_map = []
        for mid in msg_ids:
            data, ext, err = download_line_bytes(str(mid), token)
            if data is None:
                fail_files += 1
                print(f"  FAIL download {doc.get('request_no')} msg={mid}: {err}")
                continue
            filename = f"{mid}.{ext}"
            upload_items.append((filename, data))
            id_map.append(str(mid))

        if not upload_items:
            continue

        try:
            uploaded = image_client.upload_raw_files(folder=folder, files=upload_items)
            archived = []
            for mid, info in zip(id_map, uploaded):
                archived.append({
                    "message_id": mid,
                    "s3_key": info.get("key"),
                    "url": info.get("url") or info.get("public_url"),
                })
                ok_files += 1
            col.update_one(
                {"_id": doc["_id"]},
                {
                    "$set": {
                        "archived_media": archived,
                        "media_archived": len(archived) == len(msg_ids),
                        "media_archived_at": datetime.now(timezone.utc),
                    }
                },
            )
        except Exception as e:
            fail_files += len(upload_items)
            print(f"  FAIL upload {doc.get('request_no')}: {e}")

    print(f"S3 archive summary: uploaded={ok_files}, failed={fail_files}, folder={folder}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
