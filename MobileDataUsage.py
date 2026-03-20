# ================================
# SCALABLE MOBILE DATA ANALYZER
# MULTI-TABLE + TIME RANGE FILTER
# ================================

from dotenv import load_dotenv
import boto3
import os
import json
from boto3.dynamodb.conditions import Key

# ---------- LOAD ENV ----------
load_dotenv()

# -------- USER INPUT ----------
DEVICE_ID = "346430117950"

START_DATE = "2026-03-05"
END_DATE   = "2026-03-16"

ASCUS_ID = "ASCUS00103"

# ---------- ENV CONFIG ----------
REGION = os.getenv("AWS_DEFAULT_REGION")
BUCKET_NAME = os.getenv("S3_BUCKET_NAME")

# ✅ JUST ADD TABLE NAMES HERE (SCALABLE)
DYNAMO_TABLES = [
    "mqtt_health_packet",
    "mqtt_non_warning",
    "mqtt_warning_data"
]

VIDEO_PREFIX = f"{ASCUS_ID}/warning/{DEVICE_ID}/"

# ---------- AWS CLIENTS ----------
dynamodb = boto3.resource("dynamodb", region_name=REGION)
s3 = boto3.client("s3", region_name=REGION)

# ================================
# BUILD SORT KEY RANGE
# ================================
START_KEY = f"0#{START_DATE}"
END_KEY   = f"9#{END_DATE}"

# ================================
# FETCH ITEMS WITH TIME FILTER
# ================================
def fetch_all_items(table):
    items_all = []
    last_key = None

    while True:

        params = {
            "KeyConditionExpression":
                Key("deviceId").eq(DEVICE_ID)
                & Key("warningSortKey").between(START_KEY, END_KEY),
            "ProjectionExpression": "deviceId, warningSortKey"
        }

        if last_key:
            params["ExclusiveStartKey"] = last_key

        response = table.query(**params)

        items = response.get("Items", [])
        items_all.extend(items)

        print(f"Fetched {table.name} records:", len(items_all))

        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break

    return items_all

# ================================
# CALCULATE JSON SIZE
# ================================
def calculate_json_usage(items):
    total_bytes = 0
    for item in items:
        json_str = json.dumps(item)
        total_bytes += len(json_str.encode("utf-8"))
    return total_bytes

# ================================
# CALCULATE S3 VIDEO SIZE
# ================================
def calculate_s3_usage():
    total_size = 0
    continuation_token = None

    while True:

        params = {
            "Bucket": BUCKET_NAME,
            "Prefix": VIDEO_PREFIX
        }

        if continuation_token:
            params["ContinuationToken"] = continuation_token

        response = s3.list_objects_v2(**params)

        if "Contents" in response:
            for obj in response["Contents"]:
                key = obj["Key"]
                parts = key.split("/")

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
# MAIN
# ================================
if __name__ == "__main__":

    table_usage = {}
    total_json_bytes = 0

    # 🔥 LOOP ALL TABLES AUTOMATICALLY
    for table_name in DYNAMO_TABLES:

        print(f"\nFetching {table_name}...")
        table = dynamodb.Table(table_name)

        items = fetch_all_items(table)
        usage_bytes = calculate_json_usage(items)

        table_usage[table_name] = usage_bytes
        total_json_bytes += usage_bytes

    print("\nScanning S3 videos...")
    video_bytes = calculate_s3_usage()

    total_bytes = total_json_bytes + video_bytes

    # ================================
    # REPORT
    # ================================
    print("\n=========== DATA USAGE REPORT ===========")
    print("DATE RANGE :", START_DATE, "to", END_DATE)

    for name, size in table_usage.items():
        print(f"{name} JSON Usage :", round(size/1024/1024, 2), "MB")

    print("S3 Video Usage        :", round(video_bytes/1024/1024/1024, 2), "GB")

    print("-----------------------------------------")
    print("TOTAL DATA USED       :", round(total_bytes/1024/1024/1024, 2), "GB")
    print("=========================================")