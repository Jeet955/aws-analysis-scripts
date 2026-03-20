import os
import boto3
from datetime import date, timedelta
from dotenv import load_dotenv
from boto3.dynamodb.conditions import Key
import pandas as pd
from collections import defaultdict
import traceback
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock
import time

# =========================
# WARNING CODE MAP
# =========================
WARNING_CODES = {
    "607": "Pedestrian Collision Warning - Mandatory",
    "601": "Forward Collision Warning - Mandatory",
    "642": "Camera Obstruction",
    "619": "Drowsiness Level 3",
    "618": "Drowsiness Level 2/1",
    "606": "Pedestrian Collision Warning - Preliminary",
    "600": "Forward Collision Warning - Preliminary",
    "586": "Headway Warning",
    "621": "Phone Usage",
    "603": "Lane Departure Warning",
    "625": "Distraction Warning",
    "609": "Over Speeding",
    "610": "Continuous Driving",
    "612": "Night Driving",
    "623": "Smoking",
    "638": "Yawning",
    "613": "Harsh Acceleration",
    "615": "Harsh Turning",
    "614": "Harsh Braking",
    "639": "Seatbelt Warning",
    "599": "Left Cross Traffic Alert",
    "598": "Right Cross Traffic Alert",
    "597": "Rear Left Cross Traffic Alert",
    "596": "Rear Right Cross Traffic Alert",
    "595": "Left Blind Spot",
    "594": "Right Blind Spot",
    "637": "Sudden Stoppage",
    "640": "Vehicle Idling",
    "611": "SOS",
    "641": "Regular Interval Video",
    "617": "Regular Snapshot"
}

# =========================
# LOAD ENV
# =========================
load_dotenv()

AWS_REGION     = os.getenv("AWS_DEFAULT_REGION")
BUCKET_NAME    = os.getenv("S3_BUCKET_NAME")
DDB_TABLE      = "mqtt_warning_data"
CUSTOMER_ID    = "ASCUS00242"
EVENT_TYPE     = os.getenv("EVENT_TYPE")

# How many devices to process in parallel (tune to your AWS rate limits)
MAX_WORKERS = 20

# =========================
# CUSTOM DATE RANGE
# Set both dates in YYYY-MM-DD format.
# Examples:
#   Last 7 days  → START_DATE = None,         END_DATE = None   (auto)
#   Full month   → START_DATE = "2026-01-01",  END_DATE = "2026-01-31"
#   Single day   → START_DATE = "2026-01-15",  END_DATE = "2026-01-15"
# =========================
START_DATE = "2026-02-25"   # e.g. "2026-01-01"  — None = auto (today - 7 days)
END_DATE   = "2026-03-16"   # e.g. "2026-01-31"  — None = auto (today)

DEVICE_IDS = [
    "346430133213",
    "346430133544",
    "346430014132",
    "346430134286",
    "346430134260",


]

# ─── thread-safe progress counter ───────────────────────────────────────────
_lock       = Lock()
_done_count = 0

def _tick(total):
    global _done_count
    with _lock:
        _done_count += 1
        pct = _done_count / total * 100
        print(f"  ✅  {_done_count}/{total} devices done ({pct:.1f}%)", end="\r", flush=True)

# =========================
# BOTO3 SESSION FACTORY
# Each thread gets its own clients (boto3 clients are NOT thread-safe)
# =========================
def make_clients():
    session = boto3.Session(
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        aws_session_token=os.getenv("AWS_SESSION_TOKEN"),
        region_name=AWS_REGION
    )
    s3       = session.client("s3")
    dynamodb = session.resource("dynamodb")
    return s3, dynamodb


# =========================
# S3 — single paginator pass: collects filenames + warning counts + event IDs
# (replaces 3 separate S3 sweeps with ONE)
# =========================
def scan_s3_prefix(s3, device_id, day_str):
    """
    Returns:
        s3_files        – set of mp4 filenames  (for DDB cross-check)
        total_videos    – raw mp4 count
        warning_counts  – {code: video_count}   (for daywise sheet)
        warning_events  – {code: set(event_ids)} (for pivot sheet)
    """
    prefix  = f"{CUSTOMER_ID}/{EVENT_TYPE}/{device_id}/{day_str}/"
    paginator = s3.get_paginator("list_objects_v2")

    s3_files       = set()
    warning_counts = defaultdict(int)
    warning_events = defaultdict(set)
    total_videos   = 0

    for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.lower().endswith(".mp4"):
                continue

            filename = key.split("/")[-1]
            s3_files.add(filename)
            total_videos += 1

            parts = filename.replace(".mp4", "").split("_")
            if len(parts) < 6:
                continue

            code     = parts[2]
            event_id = "_".join(parts[2:6])
            warning_counts[code] += 1
            warning_events[code].add(event_id)

    return s3_files, total_videos, dict(warning_counts), warning_events


# =========================
# DynamoDB KM lookup
# =========================
def get_device_km_for_day(table, device_id, day_str):
    try:
        formatted_day = day_str.replace("-", "_")
        response = table.query(
            KeyConditionExpression=
                Key("deviceId").eq(device_id) &
                Key("date_time").eq(formatted_day),
            ProjectionExpression="totalKmToday"
        )
        total_km = sum(
            float(item.get("totalKmToday", 0))
            for item in response.get("Items", [])
        )
        return round(total_km, 2)
    except Exception:
        traceback.print_exc()
        return 0.0


# =========================
# DynamoDB warning query (with auto-pagination)
# =========================
def query_ddb_warnings(table, device_id, day_str, s3_files):
    sort_key_prefix = f"1#{day_str}"
    total_warnings      = 0
    db_video_entries    = 0
    total_expected_vids = 0
    event_success       = 0
    full_success        = 0
    last_key            = None

    while True:
        params = {
            "KeyConditionExpression":
                Key("deviceId").eq(device_id) &
                Key("warningSortKey").begins_with(sort_key_prefix)
        }
        if last_key:
            params["ExclusiveStartKey"] = last_key

        resp  = table.query(**params)
        items = resp.get("Items", [])

        for item in items:
            total_warnings += 1
            video_files = item.get("videoFileName", [])
            if not isinstance(video_files, list):
                video_files = []

            if video_files:
                db_video_entries += 1

            expected = len(video_files)
            total_expected_vids += expected

            uploaded = sum(1 for f in video_files if f in s3_files)
            if expected > 0 and uploaded >= 1:
                event_success += 1
            if expected > 0 and uploaded == expected:
                full_success += 1

        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break

    return total_warnings, db_video_entries, total_expected_vids, event_success, full_success


# =========================
# PROCESS ONE DEVICE  (called from thread pool)
# =========================
def process_device(device_id, date_range, total_devices):
    """Returns (audit_rows, pivot_rows, s3daywise_rows)"""
    s3, dynamodb  = make_clients()
    warn_table    = dynamodb.Table(DDB_TABLE)
    km_table      = dynamodb.Table("fcw_device_current_status_replica")

    audit_rows    = []
    pivot_rows    = []
    s3day_rows    = []

    for day_str in date_range:

        # ── 1. KM ──────────────────────────────────────────────────────────
        total_km = get_device_km_for_day(km_table, device_id, day_str)

        # ── 2. S3 (single pass) ────────────────────────────────────────────
        s3_files, total_s3_videos, warning_counts, warning_events = \
            scan_s3_prefix(s3, device_id, day_str)

        # ── 3. DynamoDB warnings ───────────────────────────────────────────
        total_warnings, db_video_entries, total_expected_vids, \
            event_success, full_success = \
            query_ddb_warnings(warn_table, device_id, day_str, s3_files)

        # ── 4. Rates ───────────────────────────────────────────────────────
        event_success_rate = (
            round(event_success / db_video_entries * 100, 2)
            if db_video_entries else 0
        )
        full_success_rate = (
            round(full_success / total_warnings * 100, 2)
            if total_warnings else 0
        )

        # ── 5. Audit row ───────────────────────────────────────────────────
        audit_rows.append({
            "DeviceId":                  device_id,
            "Date":                      day_str,
            "Total_KM":                  total_km,
            "Total_Warnings_in_DB":      total_warnings,
            "Warnings_With_Video_in_DB": db_video_entries,
            "Expected_Videos_DB":        total_expected_vids,
            "Available_S3_Videos":       total_s3_videos,
            "Event_Success_%":           event_success_rate,
            "Full_Completion_%":         full_success_rate,
        })

        # ── 6. Pivot row ───────────────────────────────────────────────────
        pivot_row = {"DeviceId": device_id, "Date": day_str}
        total_events = 0
        for code in WARNING_CODES:
            cnt = len(warning_events.get(code, set()))
            pivot_row[code] = cnt
            total_events   += cnt
        pivot_row["Total_Events"] = total_events
        pivot_rows.append(pivot_row)

        # ── 7. S3 Daywise row ──────────────────────────────────────────────
        s3_row = {
            "DeviceId":       device_id,
            "Date":           day_str,
            "Total_S3_Videos": total_s3_videos,
        }
        for code in WARNING_CODES:
            s3_row[code] = warning_counts.get(code, 0)
        s3day_rows.append(s3_row)

    _tick(total_devices)
    return audit_rows, pivot_rows, s3day_rows


# =========================
# MAIN
# =========================
def main():
    t0 = time.time()

    # Build date range — uses custom START_DATE / END_DATE if set at the top
    start = (
        date.fromisoformat(START_DATE)
        if START_DATE
        else date.today() - timedelta(days=7)
    )
    end = (
        date.fromisoformat(END_DATE)
        if END_DATE
        else date.today()
    )
    if start > end:
        raise ValueError(f"START_DATE ({start}) must be <= END_DATE ({end})")

    date_range = []
    d = start
    while d <= end:
        date_range.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)

    total_devices = len(DEVICE_IDS)
    print(f"\n📅  Date range: {start} → {end}  ({len(date_range)} days)")
    print(f"🚀  Processing {total_devices} devices × {len(date_range)} days "
          f"with {MAX_WORKERS} parallel workers …\n")

    all_audit  = []
    all_pivot  = []
    all_s3day  = []

    # ── Parallel execution ─────────────────────────────────────────────────
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {
            pool.submit(process_device, dev, date_range, total_devices): dev
            for dev in DEVICE_IDS
        }
        for fut in as_completed(futures):
            dev = futures[fut]
            try:
                audit_rows, pivot_rows, s3day_rows = fut.result()
                all_audit.extend(audit_rows)
                all_pivot.extend(pivot_rows)
                all_s3day.extend(s3day_rows)
            except Exception:
                print(f"\n⚠️  Device {dev} failed:")
                traceback.print_exc()

    print(f"\n\n✅  Data collection done in {time.time()-t0:.1f}s  — writing CSVs …")

    # ── Rename warning codes to readable labels ────────────────────────────
    rename_dict = {
        code: f"{code} - {WARNING_CODES[code]}"
        for code in WARNING_CODES
    }

    # ─────────────────────────────────────────────────────────────────────────
    # SHEET 1 — Upload Audit Report
    # ─────────────────────────────────────────────────────────────────────────
    audit_df = pd.DataFrame(all_audit).sort_values(["DeviceId", "Date"])

    # ─────────────────────────────────────────────────────────────────────────
    # SHEET 2 — Warning Pivot (event-level counts per device per day)
    # ─────────────────────────────────────────────────────────────────────────
    pivot_df = pd.DataFrame(all_pivot).sort_values(["DeviceId", "Date"])
    pivot_df.rename(columns=rename_dict, inplace=True)
    pivot_cols = (
        ["DeviceId", "Date"] +
        [rename_dict[c] for c in WARNING_CODES] +
        ["Total_Events"]
    )
    pivot_df = pivot_df[pivot_cols]

    # ─────────────────────────────────────────────────────────────────────────
    # SHEET 3 — S3 Daywise Video Breakdown
    # ─────────────────────────────────────────────────────────────────────────
    s3day_df = pd.DataFrame(all_s3day).sort_values(["DeviceId", "Date"])
    s3day_df.rename(columns=rename_dict, inplace=True)
    s3day_cols = (
        ["DeviceId", "Date", "Total_S3_Videos"] +
        [rename_dict[c] for c in WARNING_CODES]
    )
    s3day_df = s3day_df[s3day_cols]

    # ─────────────────────────────────────────────────────────────────────────
    # SHEET 4 — Summary (one row per device, aggregated across all days)
    # ─────────────────────────────────────────────────────────────────────────
    summary_df = (
        audit_df
        .groupby("DeviceId")
        .agg(
            Total_Days              = ("Date",                      "count"),
            Total_KM                = ("Total_KM",                  "sum"),
            Total_Warnings_in_DB    = ("Total_Warnings_in_DB",      "sum"),
            Warnings_With_Video_DB  = ("Warnings_With_Video_in_DB", "sum"),
            Expected_Videos_DB      = ("Expected_Videos_DB",        "sum"),
            Available_S3_Videos     = ("Available_S3_Videos",       "sum"),
            Avg_Event_Success_pct   = ("Event_Success_%",           "mean"),
            Avg_Full_Completion_pct = ("Full_Completion_%",         "mean"),
        )
        .reset_index()
    )
    summary_df["Total_KM"]                = summary_df["Total_KM"].round(2)
    summary_df["Avg_Event_Success_pct"]   = summary_df["Avg_Event_Success_pct"].round(2)
    summary_df["Avg_Full_Completion_pct"] = summary_df["Avg_Full_Completion_pct"].round(2)
    summary_df.sort_values("DeviceId", inplace=True)

    # ─────────────────────────────────────────────────────────────────────────
    # WRITE EVERYTHING INTO ONE EXCEL FILE  (4 sheets)
    # ─────────────────────────────────────────────────────────────────────────
    output_path = "upload_audit_all_devices.xlsx"
    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        summary_df.to_excel(writer, sheet_name="Summary",           index=False)
        audit_df  .to_excel(writer, sheet_name="Upload Audit",      index=False)
        pivot_df  .to_excel(writer, sheet_name="Warning Pivot",     index=False)
        s3day_df  .to_excel(writer, sheet_name="S3 Daywise Breakdown", index=False)

    elapsed = time.time() - t0
    print(f"✅  {output_path} written  ({elapsed:.1f}s total)")
    print(f"\n📋  Sheet summary:")
    print(f"    • Summary             — {len(summary_df)} devices")
    print(f"    • Upload Audit        — {len(audit_df)} rows")
    print(f"    • Warning Pivot       — {len(pivot_df)} rows")
    print(f"    • S3 Daywise Breakdown— {len(s3day_df)} rows")


if __name__ == "__main__":
    main()