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

# ---------------- AWS DYNAMODB CLIENT ----------------
dynamodb = boto3.resource(
    'dynamodb',
    region_name=REGION_NAME,
    aws_access_key_id=ACCESS_KEY,
    aws_secret_access_key=SECRET_KEY,
    aws_session_token=SESSION_TOKEN
)

# ---------------- UTILS ----------------
def extract_timestamp_from_sortkey(sort_key):
    """Extract timestamp from sort key."""
    try:
        if not sort_key or "#" not in sort_key:
            return None
        parts = sort_key.split("#")
        if len(parts) >= 2:
            return datetime.strptime(parts[1], "%Y-%m-%d:%H:%M:%S")
    except Exception as e:
        print(f"⚠ Failed to parse sort key '{sort_key}': {e}")
    return None

# ---------------- LOAD FCW WARNINGS ----------------
def load_fcw_warnings_from_dynamodb(device_id, start_time_str, end_time_str, table_name="fcw-warnings"):
    table = dynamodb.Table(table_name)
    start_sort_key = f"0#{start_time_str}#000"
    end_sort_key   = f"0#{end_time_str}#999"
    all_items = []

    response = table.query(
        KeyConditionExpression=Key('device_id').eq(device_id) &
                               Key('warningSortKey').between(start_sort_key, end_sort_key),
        ScanIndexForward=True
    )
    all_items.extend(response.get('Items', []))

    while 'LastEvaluatedKey' in response:
        response = table.query(
            KeyConditionExpression=Key('device_id').eq(device_id) &
                                   Key('warningSortKey').between(start_sort_key, end_sort_key),
            ExclusiveStartKey=response['LastEvaluatedKey'],
            ScanIndexForward=True
        )
        all_items.extend(response.get('Items', []))

    df = pd.DataFrame(all_items)
    if df.empty:
        return df

    df['generated_datetime'] = df['warningSortKey'].apply(extract_timestamp_from_sortkey)
    df['cloud_datetime'] = pd.to_datetime(df['createdTimeAtCloud'], errors='coerce')
    df = df.dropna(subset=['generated_datetime', 'cloud_datetime'])

    start_dt = datetime.strptime(start_time_str, "%Y-%m-%d:%H:%M:%S")
    end_dt   = datetime.strptime(end_time_str, "%Y-%m-%d:%H:%M:%S")
    df = df[(df['generated_datetime'] >= start_dt) & (df['generated_datetime'] <= end_dt)]

    df['time_diff_seconds'] = (df['cloud_datetime'] - df['generated_datetime']).dt.total_seconds()
    return df

# ---------------- LOAD IGNITION STATE ----------------
def load_ignition_from_dynamodb(deviceId, start_time_str, end_time_str, table_name="mqtt_non_warning"):
    table = dynamodb.Table(table_name)
    start_sort_key = f"0#{start_time_str}#000"
    end_sort_key   = f"0#{end_time_str}#999"
    all_items = []

    response = table.query(
        KeyConditionExpression=Key('deviceId').eq(deviceId) &
                               Key('warningSortKey').between(start_sort_key, end_sort_key),
        ScanIndexForward=True
    )
    all_items.extend(response.get('Items', []))

    while 'LastEvaluatedKey' in response:
        response = table.query(
            KeyConditionExpression=Key('deviceId').eq(deviceId) &
                                   Key('warningSortKey').between(start_sort_key, end_sort_key),
            ExclusiveStartKey=response['LastEvaluatedKey'],
            ScanIndexForward=True
        )
        all_items.extend(response.get('Items', []))

    df = pd.DataFrame(all_items)
    if df.empty:
        return df

    df['generated_datetime'] = df['warningSortKey'].apply(extract_timestamp_from_sortkey)
    df = df.dropna(subset=['generated_datetime'])

    start_dt = datetime.strptime(start_time_str, "%Y-%m-%d:%H:%M:%S")
    end_dt   = datetime.strptime(end_time_str, "%Y-%m-%d:%H:%M:%S")
    df = df[(df['generated_datetime'] >= start_dt) & (df['generated_datetime'] <= end_dt)]

    # Rename for merging consistency
    df.rename(columns={'deviceId':'device_id'}, inplace=True)

    return df[['device_id', 'generated_datetime', 'ignitionState']]

# ---------------- SAVE CSV ----------------
def save_to_csv(df, csv_filepath):
    df.to_csv(csv_filepath, index=False)
    print(f"💾 Data saved to: {csv_filepath}")

# ---------------- MAIN EXECUTION ----------------
if __name__ == "__main__":
    device_id = "346430010643"
    start_time_str = "2025-09-24:00:00:00"
    end_time_str   = "2025-09-24:19:00:00"
    os.makedirs(device_id, exist_ok=True)

    # Load FCW warnings
    fcw_df = load_fcw_warnings_from_dynamodb(device_id, start_time_str, end_time_str)
    print(f"✅ FCW records loaded: {len(fcw_df)}")

    # Load ignition state
    ign_df = load_ignition_from_dynamodb(device_id, start_time_str, end_time_str)
    print(f"✅ Ignition records loaded: {len(ign_df)}")

    # Merge on closest timestamp
    merged_df = pd.merge_asof(fcw_df.sort_values('generated_datetime'),
                              ign_df.sort_values('generated_datetime'),
                              on='generated_datetime',
                              direction='backward')

    if not merged_df.empty:
        avg_delay = merged_df['time_diff_seconds'].mean()
        merged_df['inter_arrival_sec'] = merged_df['generated_datetime'].diff().dt.total_seconds()

        # Infer ignition mode based on device behavior
        def infer_state(interval):
            if pd.isna(interval):
                return "Unknown"
            elif interval <= 20:
                return "Running / Ignition ON"      # Whitelisted mode (~10s)
            elif interval <= 180:
                return "Post-Ignition / Idle"       # After ignition off, runs ~3 min
            elif interval >= 900:
                return "Sleep Mode"                  # Sleep, data every 15 min
            else:
                return "Intermediate / Idle"

        merged_df['ignition_inferred'] = merged_df['inter_arrival_sec'].apply(infer_state)

        # Save CSV with both actual and inferred ignition states
        csv_path = os.path.join(device_id, f"{device_id}_fcw_ignition_{start_time_str.replace(':','-')}_{end_time_str.replace(':','-')}.csv")
        export_columns = [
            'device_id', 
            'generated_datetime', 
            'createdTimeAtCloud', 
            'warningSortKey', 
            'time_diff_seconds', 
            'ignitionState',      # actual from MQTT
            'ignition_inferred'   # inferred mode
        ]
        export_columns = [col for col in export_columns if col in merged_df.columns]
        save_to_csv(merged_df[export_columns], csv_path)

        # ---------------- PLOT ----------------
        plt.figure(figsize=(12,6))
        colors = {
            'Running / Ignition ON':'green',
            'Post-Ignition / Idle':'blue',
            'Sleep Mode':'orange',
            'Intermediate / Idle':'purple',
            'Unknown':'grey'
        }
        for state in merged_df['ignition_inferred'].unique():
            state_df = merged_df[merged_df['ignition_inferred']==state]
            plt.scatter(state_df['generated_datetime'], state_df['time_diff_seconds'], 
                        color=colors[state], label=state, s=20)

        plt.plot(merged_df['generated_datetime'], merged_df['time_diff_seconds'], linestyle='-', alpha=0.3)
        plt.axhline(y=avg_delay, color='r', linestyle='--', label=f'Avg Delay: {avg_delay:.2f}s')
        plt.title('FCW Time Difference vs Generated Time with Ignition State')
        plt.xlabel('Generated Datetime')
        plt.ylabel('Time Difference (seconds)')
        plt.xticks(rotation=45)
        plt.legend()
        plt.grid(True)
        plt.tight_layout()
        plt.savefig(os.path.join(device_id, f"{device_id}_fcw_ignition_plot.png"), dpi=300)
        plt.show()
