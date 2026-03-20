import boto3
import pandas as pd
from datetime import datetime
from boto3.dynamodb.conditions import Key
import os
from dotenv import load_dotenv
import matplotlib.pyplot as plt

# ---------------- CONFIG & ENV LOADING ----------------
load_dotenv()

ACCESS_KEY = os.getenv("AWS_ACCESS_KEY")
SECRET_KEY = os.getenv("AWS_SECRET_KEY")
SESSION_TOKEN = os.getenv("AWS_SESSION_TOKEN")
REGION_NAME = os.getenv("AWS_REGION")

if not all([ACCESS_KEY, SECRET_KEY, REGION_NAME]):
    raise ValueError("❌ AWS credentials or region missing in .env")

# ---------------- AWS DYNAMODB RESOURCE ----------------
dynamodb = boto3.resource(
    "dynamodb",
    region_name=REGION_NAME,
    aws_access_key_id=ACCESS_KEY,
    aws_secret_access_key=SECRET_KEY,
    aws_session_token=SESSION_TOKEN
)

# ---------------- UTILS ----------------
def extract_timestamp_from_sortkey(sort_key):
    try:
        if not sort_key or "#" not in sort_key:
            return None
        parts = sort_key.split("#")
        return datetime.strptime(parts[1], "%Y-%m-%d:%H:%M:%S")
    except Exception as e:
        print(f"⚠ Failed to parse sort key {sort_key}: {e}")
        return None


def query_dynamodb(device_id, start_time_str, end_time_str,
                   table_name, partition_key, sort_key):

    table = dynamodb.Table(table_name)

    start_sort_key = f"0#{start_time_str}#000"
    end_sort_key   = f"0#{end_time_str}#999"

    items = []
    response = table.query(
        KeyConditionExpression=
            Key(partition_key).eq(device_id) &
            Key(sort_key).between(start_sort_key, end_sort_key),
        ScanIndexForward=True
    )

    items.extend(response.get("Items", []))

    while "LastEvaluatedKey" in response:
        response = table.query(
            KeyConditionExpression=
                Key(partition_key).eq(device_id) &
                Key(sort_key).between(start_sort_key, end_sort_key),
            ExclusiveStartKey=response["LastEvaluatedKey"],
            ScanIndexForward=True
        )
        items.extend(response.get("Items", []))

    return pd.DataFrame(items)

# ---------------- LOADERS ----------------
def load_fcw_warnings_from_dynamodb(device_id, start, end,
                                   table_name="fcw-warnings"):

    df = query_dynamodb(
        device_id, start, end,
        table_name,
        partition_key="device_id",
        sort_key="warningSortKey"
    )

    print(f"📥 {table_name}: {len(df)} records")

    if df.empty:
        return df

    df["generated_datetime"] = df["warningSortKey"].apply(extract_timestamp_from_sortkey)
    df["cloud_datetime"] = pd.to_datetime(df["createdTimeAtCloud"], errors="coerce")

    df.dropna(subset=["generated_datetime", "cloud_datetime"], inplace=True)

    df["time_diff_seconds"] = (
        df["cloud_datetime"] - df["generated_datetime"]
    ).dt.total_seconds()

    return df


def load_ignition_from_dynamodb(device_id, start, end,
                                table_name="mqtt_non_warning"):

    df = query_dynamodb(
        device_id, start, end,
        table_name,
        partition_key="deviceId",
        sort_key="warningSortKey"
    )

    print(f"📥 {table_name}: {len(df)} records")

    if df.empty:
        return df

    df["generated_datetime"] = df["warningSortKey"].apply(extract_timestamp_from_sortkey)
    df.dropna(subset=["generated_datetime"], inplace=True)

    if "ignitionState" in df.columns:
        df["ignitionState"] = df["ignitionState"].astype(int)
    else:
        df["ignitionState"] = None

    return df[["generated_datetime", "ignitionState"]]

# ---------------- CATEGORY ----------------
def categorize_records(df):

    print(df.head(5))
    df = df.sort_values("generated_datetime").reset_index(drop=True)

    df["prev_generated"] = df["generated_datetime"].shift(1)
    df["delta_seconds"] = (
        df["generated_datetime"] - df["prev_generated"]
    ).dt.total_seconds()

    df["category"] = "Sleep Mode"

    df.loc[df["ignitionState"] == 1, "category"] = "Vehicle Running"
    df.loc[
        (df["ignitionState"] == 0) & (df["delta_seconds"] <= 15),
        "category"
    ] = "Whitelisting"

    return df

# ---------------- SAVE CSV ----------------
def save_to_csv(df, folder, filename):
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, filename)
    df.to_csv(path, index=False)
    print(f"💾 CSV saved: {path}")

# ---------------- PLOT ----------------
def plot_time_diff(df, folder, filename):
    os.makedirs(folder, exist_ok=True)

    colors = {
        "Vehicle Running": "green",
        "Whitelisting": "blue",
        "Sleep Mode": "orange"
    }

    plt.figure(figsize=(12, 6))

    for cat, color in colors.items():
        sub = df[df["category"] == cat]
        plt.scatter(sub["generated_datetime"], sub["time_diff_seconds"],
                    c=color, s=20, label=cat)

    plt.xlabel("Generated Time")
    plt.ylabel("Cloud Delay (seconds)")
    plt.title("FCW Delay Analysis")
    plt.legend()
    plt.grid(True)
    plt.tight_layout()

    path = os.path.join(folder, filename)
    plt.savefig(path, dpi=300)
    plt.show()

    print(f"📊 Plot saved: {path}")

# ---------------- MAIN ----------------
if __name__ == "__main__":

    device_id = "346430134260"
    start_time = "2026-01-27:00:00:00"
    end_time   = "2026-02-03:00:00:00"

    output_dir = device_id

    fcw_df = load_fcw_warnings_from_dynamodb(device_id, start_time, end_time)
    print("fcw_df")
    print(fcw_df.head(5))

    ign_df = load_ignition_from_dynamodb(device_id, start_time, end_time)
    print("ign_df")
    print(ign_df.head(5))

    if fcw_df.empty:
        print("❌ No FCW data found")
        exit()

    if not ign_df.empty:
        merged_df = pd.merge_asof(
            fcw_df.sort_values("generated_datetime"),
            ign_df.sort_values("generated_datetime"),
            on="generated_datetime",
            direction="backward"
        )
    else:
        merged_df = fcw_df.copy()
        merged_df["ignitionState"] = None

    # Fix ignition column name after merge
    if "ignitionState_y" in merged_df.columns:
        merged_df["ignitionState"] = merged_df["ignitionState_y"]
        merged_df.drop(columns=["ignitionState_y"], inplace=True)

    print("merged_df: ",merged_df.head(5))
    merged_df = categorize_records(merged_df)

    print(f"📊 Avg delay: {merged_df['time_diff_seconds'].mean():.2f}s")
    print(f"📈 Variance: {merged_df['time_diff_seconds'].var():.2f}")

    save_to_csv(
        merged_df,
        output_dir,
        f"fcw_{start_time.replace(':','-')}_to_{end_time.replace(':','-')}.csv"
    )

    plot_time_diff(
        merged_df,
        output_dir,
        f"fcw_{start_time.replace(':','-')}_to_{end_time.replace(':','-')}.png"
    )
