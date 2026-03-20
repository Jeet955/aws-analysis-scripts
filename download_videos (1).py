import os
import boto3
from datetime import datetime, timedelta
from dotenv import load_dotenv
from pathlib import Path

# ── Load .env ──────────────────────────────────────────────────────────────────
load_dotenv()

AWS_ACCESS_KEY_ID     = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION            = os.getenv("AWS_DEFAULT_REGION", "ap-south-1")
S3_BUCKET             = os.getenv("S3_BUCKET", "vp2-vendor-data")
S3_PREFIX             = os.getenv("S3_PREFIX", "warning")
DEVICE_ID             = os.getenv("DEVICE_ID")
START_DATE            = os.getenv("START_DATE")   # YYYY-MM-DD
END_DATE              = os.getenv("END_DATE")     # YYYY-MM-DD
WARNING_CODE          = os.getenv("WARNING_CODE", "13")

# ── Warning code → folder name mapping ────────────────────────────────────────
WARNING_MAP = {
    "1":   "FCW",
    "2":   "PCW",
    "3":   "LDW",
    "11":  "Distraction_Warning",
    "12":  "Tired_Warning_Drowsiness",
    "15":  "Tired_Warning_Drowsiness",
    "13":  "Seat_Belt",
    "6":   "HB",
    "7":   "HA",
    "8":   "OS",
    "9":   "Phone_Calling_Warning",
    "10":  "Smoking_Warning",
    "255": "Gsensor_Collision_Warning",
    "254": "Emergency_Button_SOS",
    "14":  "Yawning",
    "16":  "Camera_Block",
}

def validate_config():
    missing = []
    for var in ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "DEVICE_ID", "START_DATE", "END_DATE"]:
        if not os.getenv(var):
            missing.append(var)
    if missing:
        raise ValueError(f"Missing required .env variables: {', '.join(missing)}")

def get_date_range(start: str, end: str):
    """Generate list of date strings YYMMDD between start and end (inclusive)."""
    start_dt = datetime.strptime(start, "%Y-%m-%d")
    end_dt   = datetime.strptime(end,   "%Y-%m-%d")
    dates = []
    current = start_dt
    while current <= end_dt:
        # S3 folder uses format: 2026-03-12
        dates.append(current.strftime("%Y-%m-%d"))
        current += timedelta(days=1)
    return dates

def download_videos():
    validate_config()

    warning_folder = WARNING_MAP.get(WARNING_CODE, f"Warning_Code_{WARNING_CODE}")
    dates          = get_date_range(START_DATE, END_DATE)

    # ── boto3 client ───────────────────────────────────────────────────────────
    s3 = boto3.client(
        "s3",
        aws_access_key_id     = AWS_ACCESS_KEY_ID,
        aws_secret_access_key = AWS_SECRET_ACCESS_KEY,
        region_name           = AWS_REGION,
    )

    total_downloaded = 0
    total_skipped    = 0
    total_failed     = 0

    print(f"\n{'='*60}")
    print(f"  S3 Video Downloader")
    print(f"{'='*60}")
    print(f"  Bucket      : {S3_BUCKET}")
    print(f"  Device ID   : {DEVICE_ID}")
    print(f"  Warning     : {WARNING_CODE} → {warning_folder}")
    print(f"  Date range  : {START_DATE} → {END_DATE} ({len(dates)} days)")
    print(f"{'='*60}\n")

    for date_str in dates:
        # S3 key prefix: warning/{device_id}/{date}/
        prefix = f"{S3_PREFIX}/{DEVICE_ID}/{date_str}/"

        print(f"📅 Scanning: {prefix}")

        try:
            paginator = s3.get_paginator("list_objects_v2")
            pages     = paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix)

            date_count = 0
            for page in pages:
                for obj in page.get("Contents", []):
                    key      = obj["Key"]
                    filename = key.split("/")[-1]

                    # ── Filter by warning code ─────────────────────────────
                    # Filename format: {warning_code}_{xx}_{device_id}_{date}_{time}.mp4
                    parts = filename.split("_")
                    if not parts:
                        continue

                    file_warning_code = parts[0]
                    if file_warning_code != WARNING_CODE:
                        continue

                    # ── Local path: ./{warning_folder}/{filename} ──────────
                    local_dir  = Path(warning_folder)
                    local_dir.mkdir(parents=True, exist_ok=True)
                    local_path = local_dir / filename

                    # Skip if already downloaded
                    if local_path.exists() and local_path.stat().st_size == obj["Size"]:
                        print(f"   ⏭  Skipped (exists): {filename}")
                        total_skipped += 1
                        continue

                    # ── Download ───────────────────────────────────────────
                    try:
                        size_mb = obj["Size"] / (1024 * 1024)
                        print(f"   ⬇  Downloading ({size_mb:.1f} MB): {filename}")
                        s3.download_file(S3_BUCKET, key, str(local_path))
                        print(f"   ✅ Saved: {local_path}")
                        total_downloaded += 1
                        date_count += 1
                    except Exception as e:
                        print(f"   ❌ Failed {filename}: {e}")
                        total_failed += 1

            if date_count == 0:
                print(f"   ℹ️  No matching files found for {date_str}\n")
            else:
                print(f"   📦 {date_count} file(s) downloaded for {date_str}\n")

        except Exception as e:
            print(f"   ❌ Error listing {prefix}: {e}\n")

    print(f"\n{'='*60}")
    print(f"  ✅ Downloaded : {total_downloaded}")
    print(f"  ⏭  Skipped   : {total_skipped}")
    print(f"  ❌ Failed     : {total_failed}")
    print(f"  📁 Saved to  : ./{warning_folder}/")
    print(f"{'='*60}\n")

if __name__ == "__main__":
    download_videos()
