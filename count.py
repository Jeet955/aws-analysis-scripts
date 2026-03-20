import os
import csv
import boto3
from datetime import datetime, timedelta
from dotenv import load_dotenv
from pathlib import Path
from collections import defaultdict

# ── Load .env ─────────────────────────────────────────────
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / ".env")

AWS_ACCESS_KEY_ID     = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_SESSION_TOKEN     = os.getenv("AWS_SESSION_TOKEN")
AWS_REGION            = os.getenv("AWS_DEFAULT_REGION", "ap-south-1")

S3_BUCKET = os.getenv("S3_BUCKET", "vp2-vendor-data")
S3_PREFIX = os.getenv("S3_PREFIX", "warning")

START_DATE = os.getenv("START_DATE")
END_DATE   = os.getenv("END_DATE")

DEVICE_IDS_RAW = os.getenv("DEVICE_IDS", os.getenv("DEVICE_ID", ""))
DEVICE_IDS = [d.strip().strip('"') for d in DEVICE_IDS_RAW.split(",") if d.strip()]


# ── Date range ────────────────────────────────────────────
def get_date_range(start, end):
    start_dt = datetime.strptime(start, "%Y-%m-%d")
    end_dt   = datetime.strptime(end, "%Y-%m-%d")

    dates = []
    current = start_dt

    while current <= end_dt:
        dates.append(current.strftime("%Y-%m-%d"))
        current += timedelta(days=1)

    return dates


def main():

    if not all([
        AWS_ACCESS_KEY_ID,
        AWS_SECRET_ACCESS_KEY,
        START_DATE,
        END_DATE,
        DEVICE_IDS
    ]):
        raise ValueError(
            "Missing required .env variables"
        )

    dates = get_date_range(START_DATE, END_DATE)

    s3 = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        aws_session_token=AWS_SESSION_TOKEN,
        region_name=AWS_REGION,
    )

    print(
        f"\nScanning {len(DEVICE_IDS)} device(s) "
        f"from {START_DATE} to {END_DATE}...\n"
    )

    # data[device][date] = count
    data = defaultdict(lambda: defaultdict(int))

    # ─────────────────────────────────────────────
    # Scan S3
    # ─────────────────────────────────────────────

    for device_id in DEVICE_IDS:

        print(f"  📡 Device: {device_id}")

        for date_str in dates:

            prefix = f"{S3_PREFIX}/{device_id}/{date_str}/"

            count = 0

            try:

                paginator = s3.get_paginator("list_objects_v2")

                for page in paginator.paginate(
                    Bucket=S3_BUCKET,
                    Prefix=prefix,
                ):

                    for obj in page.get("Contents", []):

                        filename = obj["Key"].split("/")[-1]

                        if filename.endswith((".mp4", ".jpg")):
                            count += 1

            except Exception as e:

                print(f"    ❌ Error {prefix}: {e}")

            # ✅ ALWAYS save count
            data[device_id][date_str] = count

            if count > 0:
                print(f"    {date_str}: {count} file(s)")
            else:
                print(f"    {date_str}: no files")

    # ─────────────────────────────────────────────
    # Write CSV
    # ─────────────────────────────────────────────

    csv_path = Path(
        f"s3_summary_{START_DATE}_to_{END_DATE}.csv"
    )

    grand_total = 0

    with open(
        csv_path,
        "w",
        newline="",
        encoding="utf-8",
    ) as f:

        writer = csv.writer(f)

        writer.writerow(
            ["device_id", "date", "total_files"]
        )

        for device_id in DEVICE_IDS:

            for i, date_str in enumerate(dates):

                count = data[device_id].get(
                    date_str,
                    0,
                )

                grand_total += count

                if i == 0:
                    writer.writerow(
                        [device_id, date_str, count]
                    )
                else:
                    writer.writerow(
                        ["", date_str, count]
                    )

        writer.writerow(
            ["Total Result", "", grand_total]
        )

    print(
        f"\n✅ CSV saved → {csv_path}"
    )

    print(
        f"   Grand total: {grand_total} files\n"
    )


if __name__ == "__main__":
    main()