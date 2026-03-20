# ================================
# SCALABLE MOBILE DATA ANALYZER
# MULTI-DEVICE + MULTITHREADING
# ================================

from dotenv import load_dotenv
import boto3
import os
import json
import csv
from boto3.dynamodb.conditions import Key
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

# ---------- LOAD ENV ----------
load_dotenv()

# -------- CONFIG ----------
START_DATE = "2026-03-05"
END_DATE   = "2026-03-15"

ASCUS_ID   = "ASCUS00103"
DEVICES_CSV = "devices.csv"        # CSV file with "Device Id" column

MAX_WORKERS = 20                   # Number of parallel threads

# ---------- ENV CONFIG ----------
REGION      = os.getenv("AWS_DEFAULT_REGION")
BUCKET_NAME = os.getenv("S3_BUCKET_NAME")

# ✅ JUST ADD TABLE NAMES HERE (SCALABLE)
DYNAMO_TABLES = [
    "mqtt_health_packet",
    "mqtt_non_warning",
    "mqtt_warning_data"
]

# ---------- AWS CLIENTS (shared, thread-safe for read ops) ----------
dynamodb = boto3.resource("dynamodb", region_name=REGION)
s3       = boto3.client("s3", region_name=REGION)

# ---------- SORT KEY RANGE ----------
START_KEY = f"0#{START_DATE}"
END_KEY   = f"9#{END_DATE}"

# ---------- PRINT LOCK (prevent garbled output) ----------
print_lock = Lock()

def safe_print(*args, **kwargs):
    with print_lock:
        print(*args, **kwargs)


# ================================
# LOAD DEVICE IDS FROM CSV
# ================================
def load_device_ids(csv_path: str) -> list[str]:
    device_ids = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            device_id = row.get("Device Id", "").strip()
            if device_id:
                device_ids.append(device_id)
    return device_ids


# ================================
# FETCH ITEMS WITH TIME FILTER
# ================================
def fetch_all_items(table, device_id: str) -> list:
    items_all = []
    last_key  = None

    while True:
        params = {
            "KeyConditionExpression":
                Key("deviceId").eq(device_id)
                & Key("warningSortKey").between(START_KEY, END_KEY),
            "ProjectionExpression": "deviceId, warningSortKey"
        }
        if last_key:
            params["ExclusiveStartKey"] = last_key

        response  = table.query(**params)
        items     = response.get("Items", [])
        items_all.extend(items)

        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break

    return items_all


# ================================
# CALCULATE JSON SIZE
# ================================
def calculate_json_usage(items: list) -> int:
    total_bytes = 0
    for item in items:
        total_bytes += len(json.dumps(item).encode("utf-8"))
    return total_bytes


# ================================
# CALCULATE S3 VIDEO SIZE
# ================================
def calculate_s3_usage(device_id: str) -> int:
    video_prefix       = f"{ASCUS_ID}/warning/{device_id}/"
    total_size         = 0
    continuation_token = None

    while True:
        params = {"Bucket": BUCKET_NAME, "Prefix": video_prefix}
        if continuation_token:
            params["ContinuationToken"] = continuation_token

        response = s3.list_objects_v2(**params)

        if "Contents" in response:
            for obj in response["Contents"]:
                parts = obj["Key"].split("/")
                if len(parts) >= 4:
                    date_folder = parts[3]
                    if START_DATE <= date_folder <= END_DATE:
                        total_size += obj["Size"]

        if response.get("IsTruncated"):
            continuation_token = response["NextContinuationToken"]
        else:
            break

    return total_size


# ================================
# PROCESS A SINGLE DEVICE
# ================================
def process_device(device_id: str, done_counter: list, total: int) -> dict:
    table_usage      = {}
    total_json_bytes = 0

    # Query all DynamoDB tables
    for table_name in DYNAMO_TABLES:
        table        = dynamodb.Table(table_name)
        items        = fetch_all_items(table, device_id)
        usage_bytes  = calculate_json_usage(items)
        table_usage[table_name] = usage_bytes
        total_json_bytes        += usage_bytes

    # Query S3 videos
    video_bytes = calculate_s3_usage(device_id)
    total_bytes = total_json_bytes + video_bytes

    result = {
        "device_id"   : device_id,
        "table_usage" : table_usage,
        "video_bytes" : video_bytes,
        "total_bytes" : total_bytes,
    }

    # Print one clean block when this device is done
    with print_lock:
        done_counter[0] += 1
        health  = round(table_usage.get("mqtt_health_packet", 0) / 1024 / 1024, 4)
        warning = round(table_usage.get("mqtt_warning_data",  0) / 1024 / 1024, 4)
        non_w   = round(table_usage.get("mqtt_non_warning",   0) / 1024 / 1024, 4)
        s3_gb   = round(video_bytes / 1024 / 1024 / 1024, 4)
        total_gb= round(total_bytes / 1024 / 1024 / 1024, 4)

        print(f"\n  ✅ [{done_counter[0]}/{total}] Device completed")
        print(f"  {'─'*40}")
        print(f"  Device ID              : {device_id}")
        print(f"  Health Packet Usage    : {health} MB")
        print(f"  Warning Data Usage     : {warning} MB")
        print(f"  Non-Warning Usage      : {non_w} MB")
        print(f"  S3 Video Usage         : {s3_gb} GB")
        print(f"  {'─'*40}")
        print(f"  Total                  : {total_gb} GB")

    return result


# ================================
# PRINT FINAL REPORT
# ================================
def print_report(results: list[dict]):
    grand_total        = 0
    grand_table_totals = {t: 0 for t in DYNAMO_TABLES}
    grand_video_total  = 0

    print("\n")
    print("=" * 55)
    print("           DATA USAGE REPORT — PER DEVICE")
    print("=" * 55)
    print(f"  DATE RANGE : {START_DATE}  →  {END_DATE}")
    print("=" * 55)

    for r in results:
        print(f"\n  Device ID : {r['device_id']}")
        print(f"  {'-'*45}")
        for table_name, size in r["table_usage"].items():
            mb = round(size / 1024 / 1024, 4)
            print(f"  {table_name:<30} : {mb:>10} MB")
            grand_table_totals[table_name] += size

        video_gb = round(r["video_bytes"] / 1024 / 1024 / 1024, 4)
        total_gb = round(r["total_bytes"] / 1024 / 1024 / 1024, 4)
        print(f"  {'S3 Video Usage':<30} : {video_gb:>10} GB")
        print(f"  {'TOTAL':<30} : {total_gb:>10} GB")

        grand_video_total += r["video_bytes"]
        grand_total       += r["total_bytes"]

    # Combined totals
    print("\n")
    print("=" * 55)
    print("           COMBINED TOTAL (ALL DEVICES)")
    print("=" * 55)
    for table_name, size in grand_table_totals.items():
        mb = round(size / 1024 / 1024, 4)
        print(f"  {table_name:<30} : {mb:>10} MB")

    print(f"  {'S3 Video Usage':<30} : {round(grand_video_total/1024/1024/1024, 4):>10} GB")
    print(f"  {'-'*47}")
    print(f"  {'GRAND TOTAL':<30} : {round(grand_total/1024/1024/1024, 4):>10} GB")
    print("=" * 55)


# ================================
# SAVE RESULTS TO CSV
# ================================
def save_csv(results: list[dict]):
    filename = f"data_usage_{START_DATE}_to_{END_DATE}.csv"

    with open(filename, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)

        # Header
        writer.writerow(["Device ID", "Data Source", "Usage (MB)", "Usage (GB)"])

        for r in results:
            device_id = r["device_id"]

            # One row per DynamoDB table
            for table_name, size_bytes in r["table_usage"].items():
                mb = round(size_bytes / 1024 / 1024, 4)
                gb = round(size_bytes / 1024 / 1024 / 1024, 4)
                writer.writerow([device_id, table_name, mb, gb])

            # One row for S3
            video_mb = round(r["video_bytes"] / 1024 / 1024, 4)
            video_gb = round(r["video_bytes"] / 1024 / 1024 / 1024, 4)
            writer.writerow([device_id, "S3 Video", video_mb, video_gb])

            # One row for device total
            total_mb = round(r["total_bytes"] / 1024 / 1024, 4)
            total_gb = round(r["total_bytes"] / 1024 / 1024 / 1024, 4)
            writer.writerow([device_id, "TOTAL", total_mb, total_gb])

            # Blank row between devices for readability
            writer.writerow([])

    print(f"\n📄 CSV saved → {filename}")


# ================================
# MAIN
# ================================
if __name__ == "__main__":

    # 1. Load device IDs from CSV
    device_ids = load_device_ids(DEVICES_CSV)
    print(f"\n🚀 Starting analysis for {len(device_ids)} device(s) | Date range: {START_DATE} → {END_DATE}\n")

    results = []
    done_counter = [0]  # mutable counter shared across threads

    # 2. Process all devices in parallel using ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(process_device, did, done_counter, len(device_ids)): did for did in device_ids}

        for future in as_completed(futures):
            device_id = futures[future]
            try:
                result = future.result()
                results.append(result)
            except Exception as e:
                safe_print(f"\n[ERROR] Device {device_id} failed: {e}")

    # 3. Sort results to match original CSV order
    order = {did: i for i, did in enumerate(device_ids)}
    results.sort(key=lambda r: order.get(r["device_id"], 9999))

    # 4. Print final report
    print_report(results)

    # 5. Save CSV
    save_csv(results)