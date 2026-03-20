import boto3
import pandas as pd
import os
from datetime import datetime, timedelta
from boto3.dynamodb.conditions import Key
from dotenv import load_dotenv
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches

# ---------------- CONFIG & ENV ----------------
load_dotenv()

ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID")
SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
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

# ---------------- LOAD DATA ----------------
def load_non_warning_data_from_dynamodb(device_id, start_time_str, end_time_str, table_name="mqtt_non_warning"):
    """Fetch non-warning data for one day"""
    table = dynamodb.Table(table_name)
    start_sort_key = f"0#{start_time_str}#000"
    end_sort_key = f"0#{end_time_str}#999"

    print(f"\n📘 Fetching data for {device_id} from {start_time_str} to {end_time_str}")

    all_items = []
    response = table.query(
        KeyConditionExpression=Key('deviceId').eq(device_id) &
                               Key('warningSortKey').between(start_sort_key, end_sort_key),
        ScanIndexForward=True
    )
    all_items.extend(response.get('Items', []))

    # Pagination
    while 'LastEvaluatedKey' in response:
        response = table.query(
            KeyConditionExpression=Key('deviceId').eq(device_id) &
                                   Key('warningSortKey').between(start_sort_key, end_sort_key),
            ExclusiveStartKey=response['LastEvaluatedKey'],
            ScanIndexForward=True
        )
        all_items.extend(response.get('Items', []))

    if not all_items:
        print("⚠️ No data found for this day.")
        return pd.DataFrame()

    df = pd.DataFrame(all_items)
    df['datetime_str'] = df['warningSortKey'].str.split("#").str[1]
    df['datetime_str'] = df['datetime_str'].str.replace(":", " ", 1)
    df['datetime'] = pd.to_datetime(df['datetime_str'], format="%Y-%m-%d %H:%M:%S", errors='coerce')
    df['date'] = df['datetime'].dt.date
    df['time'] = df['datetime'].dt.time

    print(f"✅ Loaded {len(df)} records for {start_time_str.split(':')[0]}")
    return df


# ---------------- CATEGORY ASSIGNMENT ----------------
def categorize_records(df):
    df = df.sort_values('datetime').reset_index(drop=True)
    df['category'] = None
    df['prev_datetime'] = df['datetime'].shift(1)
    df['time_diff_seconds'] = (df['datetime'] - df['prev_datetime']).dt.total_seconds()

    df.loc[df['ignitionState'] == 1, 'category'] = 'Vehicle Running'
    df.loc[(df['ignitionState'] == 0) & (df['time_diff_seconds'] <= 15), 'category'] = 'Whitelisting'
    df.loc[(df['ignitionState'] == 0) & (df['time_diff_seconds'] > 300), 'category'] = 'Sleep Mode'

    if pd.isna(df.loc[0, 'category']):
        df.loc[0, 'category'] = 'Sleep Mode' if df.loc[0, 'ignitionState'] == 0 else 'Vehicle Running'
    return df


# ---------------- PLOT FUNCTION (Sleep Mode REMOVED) ----------------
def plot_network_type_with_colored_markers(df, device_id, date_str, save_dir):
    """Plot networkType with circular markers, excluding Sleep Mode points."""
    if 'networkType' not in df.columns or 'category' not in df.columns:
        print("❌ Required columns missing.")
        return None

    df = df.sort_values('datetime')

    # --- Create figure ---
    plt.figure(figsize=(14, 9))

    # --- Main Plot: base layer ---
    plt.scatter(df['datetime'], df['networkType'],
                color='black', s=40, alpha=0.6, label='Network Type')

    # --- Define color map (Sleep Mode removed) ---
    color_map = {
        'Vehicle Running': 'green',
        'Whitelisting': 'blue' ,
        'Sleep Mode' : 'orange'  # removed intentionally
    }

    # --- Plot only Vehicle Running & Whitelisting ---
    for cat, color in color_map.items():
        subset = df[df['category'] == cat]
        plt.scatter(subset['datetime'], subset['networkType'],
                    color=color, s=70, edgecolors='k', alpha=0.9, label=cat)

    plt.title(f"Network Type with Vehicle State Markers (No Sleep Mode)\nDevice: {device_id} | Date: {date_str}",
              fontsize=14)
    plt.xlabel("Time", fontsize=12)
    plt.ylabel("Network Type", fontsize=12)
    plt.yticks(range(-1, 6))
    plt.xticks(rotation=45)
    plt.grid(True, alpha=0.3)
    plt.subplots_adjust(bottom=0.35)

    # --- Network mapping legend ---
    network_mapping = {
        -1: "UNKNOWN", 0: "NETWORK_3G", 1: "NETWORK_WIFI", 2: "NETWORK_WIRED",
        3: "NETWORK_4G", 4: "NETWORK_5G", 5: "NETWORK_2G"
    }

    legend_text = "Network Type Mapping:\n" + "\n".join([f"{v} ({k})" for k, v in network_mapping.items()])
    plt.gcf().text(0.08, 0.01, legend_text, fontsize=10, va='bottom', ha='left',
                   bbox=dict(facecolor='white', edgecolor='gray', boxstyle='round,pad=0.5'))

    # --- Signal count summary ---
    signal_counts = df['networkType'].value_counts().sort_index()
    total_count = signal_counts.sum()

    count_text = "Signal Count Summary:\n"
    for code, count in signal_counts.items():
        count_text += f"{network_mapping.get(code, str(code))}: {count}\n"
    count_text += f"\nTotal: {total_count}"

    plt.gcf().text(0.3, 0.2, count_text.strip(), fontsize=10, va='top', ha='left',
                   bbox=dict(facecolor='white', edgecolor='gray', boxstyle='round,pad=0.5'))

    # --- Vehicle State Legend (excluding Sleep Mode) ---
    handles = [mpatches.Patch(color=c, label=l) for l, c in color_map.items()]
    legend = plt.legend(handles=handles, loc='lower right',
                        bbox_to_anchor=(0.92, -0.28), ncol=len(color_map),
                        frameon=True, title="Vehicle States")
    plt.gca().add_artist(legend)

    # --- Save plot ---
    os.makedirs(save_dir, exist_ok=True)
    image_filename = f"{device_id}_{date_str}_network_vehicle_plot.png"
    image_path = os.path.join(save_dir, image_filename)
    plt.savefig(image_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"🖼️ Saved Plot (without Sleep Mode): {image_path}")

    # --- Return daily signal count dictionary (unchanged) ---
    day_count = {str(code): int(count) for code, count in signal_counts.items()}

    # Ensure all keys -1 to 5 exist
    for code in range(-1, 6):
        key = str(code)
        if key not in day_count:
            day_count[key] = 0

    day_count['Total'] = int(total_count)
    return day_count


# ---------------- MULTI-DAY EXECUTION ----------------
if __name__ == "__main__":
    device_id = "346430008308"
    start_date = datetime.strptime("2026-03-08", "%Y-%m-%d")
    days_to_fetch = 1  # Run for 5 consecutive days

    save_dir = os.path.join(os.getcwd(), device_id)
    os.makedirs(save_dir, exist_ok=True)

    summary_data = []  # To collect all days' counts

    for i in range(days_to_fetch):
        day_start = start_date + timedelta(days=i)
        day_end = day_start + timedelta(days=1)

        print(f"📅 Processing {day_start.date()}")

        # start_time = day_start.strftime("%Y-%m-%d:00:00:00")
        # end_time = day_end.strftime("%Y-%m-%d:00:00:00")

        start_time = "2026-03-08:00:00:00"
        end_time   = "2026-03-08:23:59:00"




        date_str = day_start.strftime("%Y-%m-%d")

        df = load_non_warning_data_from_dynamodb(device_id, start_time, end_time)
        if df.empty:
            continue

        df = categorize_records(df)
        day_counts = plot_network_type_with_colored_markers(df, device_id, date_str, save_dir)

        # Save daily data CSV (raw)
        csv_filename = f"{device_id}_{date_str}_network_vehicle_data.csv"
        df.to_csv(os.path.join(save_dir, csv_filename), index=False)

        # Append daily summary
        if day_counts:
            summary_data.append({
                "Date": day_start.strftime("%d-%b"),
                **day_counts
            })

    print("\n*******", summary_data)

    # --- Save Summary CSV ---
    if summary_data:
        summary_df = pd.DataFrame(summary_data)
        summary_df.insert(0, "Device_ID", device_id)
        summary_df = summary_df[["Device_ID", "Date", "-1", "0", "1", "2", "3", "4", "5", "Total"]]

        summary_csv = os.path.join(save_dir, f"{device_id}_multi_day_network_summary.csv")
        summary_df.to_csv(summary_csv, index=False, sep="\t")

        print(f"\n📊 Saved Multi-Day Summary CSV:\n{summary_csv}")
    else:
        print("⚠️ No data available for selected days.")

    print("\n✅ Completed multi-day analysis and summary generation.")
