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


# ================================================================
#  DEVICE ID LOADER  —  3 ways to provide device IDs:
#
#  WAY 1 (CSV / Excel file):
#      Set DEVICE_ID_FILE to the path of your .csv or .xlsx file.
#      Set DEVICE_ID_COLUMN to the exact column header name
#      that contains device IDs in that file.
#      Leave DEVICE_IDS_PASTE = ""
#
#  WAY 2 (Paste directly from Excel / CSV):
#      Copy the column of device IDs (Ctrl+C from Excel/CSV),
#      paste them inside the triple-quoted string DEVICE_IDS_PASTE.
#      Leave DEVICE_ID_FILE = ""
#
#  WAY 3 (Manual list):
#      Fill the DEVICE_IDS_MANUAL list with strings.
#      Leave both DEVICE_ID_FILE = "" and DEVICE_IDS_PASTE = ""
# ================================================================

# --- WAY 1: Path to your CSV or Excel file ---
DEVICE_ID_FILE   = ""           # e.g. "C:/Users/you/devices.csv"  or  "devices.xlsx"
DEVICE_ID_COLUMN = "device_id"  # Column header name in that file

# --- WAY 2: Paste directly (copy column from Excel/CSV, paste here) ---
DEVICE_IDS_PASTE = """
346430120293
346430123156
346430134997
346430120236
346430124915
346430133171
346430127587
346430119923
346430124071
346430119857
346430127595
346430130367
346430117950
346430133346
346430118339
346430118545
346430128312
"""

# --- WAY 3: Manual list (used only if WAY 1 and WAY 2 are both empty) ---
DEVICE_IDS_MANUAL = [
    # "346430009983",
    # "346430009984",
]


def load_device_ids():
    """
    Load device IDs using whichever method is configured above.
    Priority: WAY 1 (file) → WAY 2 (paste) → WAY 3 (manual list)
    """
    # WAY 1 — Load from CSV or Excel file
    if DEVICE_ID_FILE.strip():
        path = DEVICE_ID_FILE.strip()
        if not os.path.exists(path):
            raise FileNotFoundError(f"❌ Device ID file not found: {path}")

        ext = os.path.splitext(path)[1].lower()
        if ext in ['.xlsx', '.xls']:
            df = pd.read_excel(path, dtype=str)
        elif ext == '.csv':
            df = pd.read_csv(path, dtype=str)
        else:
            raise ValueError(f"❌ Unsupported file type: {ext}. Use .csv or .xlsx")

        if DEVICE_ID_COLUMN not in df.columns:
            raise ValueError(
                f"❌ Column '{DEVICE_ID_COLUMN}' not found in file.\n"
                f"   Available columns: {list(df.columns)}"
            )

        ids = df[DEVICE_ID_COLUMN].dropna().str.strip().tolist()
        # Remove any accidental decimal suffix (e.g. "346430120293.0" → "346430120293")
        ids = [i.split('.')[0] if '.' in i else i for i in ids]
        ids = [i for i in ids if i]  # drop blanks
        print(f"📂 Loaded {len(ids)} device IDs from file: {path}")
        return ids

    # WAY 2 — Parse from pasted text
    if DEVICE_IDS_PASTE.strip():
        import re
        import unicodedata

        raw_lines = DEVICE_IDS_PASTE.splitlines()
        ids = []

        for line in raw_lines:
            # Normalize unicode (removes invisible/non-breaking spaces, etc.)
            line = unicodedata.normalize("NFKC", line)

            # Strip all whitespace variants including carriage returns
            line = line.strip().strip('\r').strip('\t').strip('\xa0')

            # If multiple columns pasted (tab/comma/semicolon separated), take first column only
            cell = re.split(r'[\t,;]', line)[0].strip()

            # Strip surrounding quotes Excel sometimes wraps around values
            cell = cell.strip('"').strip("'")

            # Remove accidental decimal suffix e.g. "346430120293.0" -> "346430120293"
            cell = re.sub(r'\.0+$', '', cell)

            # Keep only digits (device IDs are purely numeric)
            cell = re.sub(r'\D', '', cell)

            if cell:
                ids.append(cell)

        # Remove duplicates while preserving order
        seen = set()
        ids = [x for x in ids if not (x in seen or seen.add(x))]

        print(f"📋 Loaded {len(ids)} device IDs from pasted text.")
        if ids:
            print(f"   First ID : {ids[0]}")
            print(f"   Last ID  : {ids[-1]}")
        return ids

    # WAY 3 — Use manual list
    if DEVICE_IDS_MANUAL:
        ids = [str(i).strip() for i in DEVICE_IDS_MANUAL if str(i).strip()]
        print(f"✍️  Loaded {len(ids)} device IDs from manual list.")
        return ids

    raise ValueError("❌ No device IDs provided. Fill in DEVICE_IDS_PASTE, DEVICE_ID_FILE, or DEVICE_IDS_MANUAL.")


# ---------------- LOAD DATA FROM DYNAMODB ----------------
def load_non_warning_data_from_dynamodb(device_id, start_time_str, end_time_str, table_name="mqtt_non_warning"):
    """Fetch non-warning data for a given time window."""
    table = dynamodb.Table(table_name)
    start_sort_key = f"0#{start_time_str}#000"
    end_sort_key   = f"0#{end_time_str}#999"

    print(f"\n📘 Fetching data for {device_id} from {start_time_str} to {end_time_str}")

    all_items = []
    response = table.query(
        KeyConditionExpression=Key('deviceId').eq(device_id) &
                               Key('warningSortKey').between(start_sort_key, end_sort_key),
        ScanIndexForward=True
    )
    all_items.extend(response.get('Items', []))

    while 'LastEvaluatedKey' in response:
        response = table.query(
            KeyConditionExpression=Key('deviceId').eq(device_id) &
                                   Key('warningSortKey').between(start_sort_key, end_sort_key),
            ExclusiveStartKey=response['LastEvaluatedKey'],
            ScanIndexForward=True
        )
        all_items.extend(response.get('Items', []))

    if not all_items:
        print(f"⚠️ No data found for device {device_id}.")
        return pd.DataFrame()

    df = pd.DataFrame(all_items)
    df['datetime_str'] = df['warningSortKey'].str.split("#").str[1]
    df['datetime_str'] = df['datetime_str'].str.replace(":", " ", 1)
    df['datetime'] = pd.to_datetime(df['datetime_str'], format="%Y-%m-%d %H:%M:%S", errors='coerce')
    df['date'] = df['datetime'].dt.date
    df['time'] = df['datetime'].dt.time

    print(f"✅ Loaded {len(df)} records for {device_id}")
    return df


# ---------------- CATEGORY ASSIGNMENT ----------------
def categorize_records(df):
    df = df.sort_values('datetime').reset_index(drop=True)
    df['category'] = None
    df['prev_datetime'] = df['datetime'].shift(1)
    df['time_diff_seconds'] = (df['datetime'] - df['prev_datetime']).dt.total_seconds()

    df.loc[df['ignitionState'] == 1, 'category'] = 'Vehicle Running'
    df.loc[(df['ignitionState'] == 0) & (df['time_diff_seconds'] <= 15),  'category'] = 'Whitelisting'
    df.loc[(df['ignitionState'] == 0) & (df['time_diff_seconds'] > 300),  'category'] = 'Sleep Mode'

    if pd.isna(df.loc[0, 'category']):
        df.loc[0, 'category'] = 'Sleep Mode' if df.loc[0, 'ignitionState'] == 0 else 'Vehicle Running'
    return df


# ---------------- PLOT ----------------
def plot_network_type_with_colored_markers(df, device_id, date_str, save_dir):
    """Plot networkType with coloured vehicle-state markers."""
    if 'networkType' not in df.columns or 'category' not in df.columns:
        print("❌ Required columns missing.")
        return None

    df = df.sort_values('datetime')

    plt.figure(figsize=(14, 9))
    plt.scatter(df['datetime'], df['networkType'],
                color='black', s=40, alpha=0.6, label='Network Type')

    color_map = {
        'Vehicle Running': 'green',
        'Whitelisting':    'blue',
        'Sleep Mode':      'orange'
    }

    for cat, color in color_map.items():
        subset = df[df['category'] == cat]
        plt.scatter(subset['datetime'], subset['networkType'],
                    color=color, s=70, edgecolors='k', alpha=0.9, label=cat)

    plt.title(f"Network Type with Vehicle State Markers\nDevice: {device_id} | Date: {date_str}", fontsize=14)
    plt.xlabel("Time", fontsize=12)
    plt.ylabel("Network Type", fontsize=12)
    plt.yticks(range(-1, 6))
    plt.xticks(rotation=45)
    plt.grid(True, alpha=0.3)
    plt.subplots_adjust(bottom=0.35)

    network_mapping = {
        -1: "UNKNOWN", 0: "NETWORK_3G", 1: "NETWORK_WIFI", 2: "NETWORK_WIRED",
         3: "NETWORK_4G", 4: "NETWORK_5G", 5: "NETWORK_2G"
    }

    legend_text = "Network Type Mapping:\n" + "\n".join([f"{v} ({k})" for k, v in network_mapping.items()])
    plt.gcf().text(0.08, 0.01, legend_text, fontsize=10, va='bottom', ha='left',
                   bbox=dict(facecolor='white', edgecolor='gray', boxstyle='round,pad=0.5'))

    signal_counts = df['networkType'].value_counts().sort_index()
    total_count   = signal_counts.sum()

    count_text = "Signal Count Summary:\n"
    for code, count in signal_counts.items():
        count_text += f"{network_mapping.get(code, str(code))}: {count}\n"
    count_text += f"\nTotal: {total_count}"

    plt.gcf().text(0.3, 0.2, count_text.strip(), fontsize=10, va='top', ha='left',
                   bbox=dict(facecolor='white', edgecolor='gray', boxstyle='round,pad=0.5'))

    handles = [mpatches.Patch(color=c, label=l) for l, c in color_map.items()]
    legend  = plt.legend(handles=handles, loc='lower right',
                         bbox_to_anchor=(0.92, -0.28), ncol=len(color_map),
                         frameon=True, title="Vehicle States")
    plt.gca().add_artist(legend)

    os.makedirs(save_dir, exist_ok=True)
    image_path = os.path.join(save_dir, f"{device_id}_{date_str}_network_vehicle_plot.png")
    plt.savefig(image_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"🖼️  Saved Plot: {image_path}")

    day_count = {str(code): int(count) for code, count in signal_counts.items()}
    for code in range(-1, 6):
        day_count.setdefault(str(code), 0)
    day_count['Total'] = int(total_count)
    return day_count


# ---------------- PER-DEVICE PROCESSING ----------------
def process_device(device_id, start_date, end_date, base_output_dir):
    """
    Run the full pipeline for a single device across every day
    from start_date up to (but not including) end_date.
    """
    save_dir = os.path.join(base_output_dir, device_id)
    os.makedirs(save_dir, exist_ok=True)

    summary_data = []
    current_day  = start_date

    while current_day < end_date:
        next_day  = current_day + timedelta(days=1)
        date_str  = current_day.strftime("%Y-%m-%d")

        # Build DynamoDB sort-key time strings for this specific day
        day_start_time = current_day.strftime("%Y-%m-%d:00:00:00")
        day_end_time   = next_day.strftime("%Y-%m-%d:00:00:00")

        print(f"\n{'='*60}")
        print(f"📅 Device: {device_id} | Day: {date_str}")
        print(f"{'='*60}")

        df = load_non_warning_data_from_dynamodb(device_id, day_start_time, day_end_time)
        if df.empty:
            print(f"⚠️ Skipping {device_id} on {date_str} — no data.")
            current_day = next_day
            continue

        df         = categorize_records(df)
        day_counts = plot_network_type_with_colored_markers(df, device_id, date_str, save_dir)

        csv_filename = f"{device_id}_{date_str}_network_vehicle_data.csv"
        df.to_csv(os.path.join(save_dir, csv_filename), index=False)
        print(f"💾 Saved CSV: {csv_filename}")

        if day_counts:
            summary_data.append({
                "Device_ID": device_id,
                "Date":      current_day.strftime("%d-%b"),
                **day_counts
            })

        current_day = next_day

    if summary_data:
        device_summary_df  = pd.DataFrame(summary_data)
        device_summary_df  = device_summary_df[["Device_ID", "Date", "-1", "0", "1", "2", "3", "4", "5", "Total"]]
        device_summary_csv = os.path.join(save_dir, f"{device_id}_multi_day_network_summary.csv")
        device_summary_df.to_csv(device_summary_csv, index=False, sep="\t")
        print(f"\n📊 Saved per-device summary: {device_summary_csv}")

    return summary_data


# ---------------- MAIN ----------------
if __name__ == "__main__":

    # ✅ ONLY CHANGE THESE TWO DATES
    # Data will be fetched for every day from START_DATE up to (but not including) END_DATE
    START_DATE = "2026-02-12"   # format: YYYY-MM-DD
    END_DATE   = "2026-02-13"   # format: YYYY-MM-DD  (this day is NOT included)
    # ────────────────────────────────────────────────────────────

    start_date = datetime.strptime(START_DATE, "%Y-%m-%d")
    end_date   = datetime.strptime(END_DATE,   "%Y-%m-%d")

    total_days = (end_date - start_date).days
    print(f"\n📆 Date range  : {START_DATE}  →  {END_DATE}  ({total_days} day(s))")

    device_ids      = load_device_ids()
    base_output_dir = os.getcwd()
    all_summary_data = []

    print(f"🚀 Starting multi-device analysis for {len(device_ids)} device(s)...\n")

    for device_id in device_ids:
        device_summary = process_device(
            device_id=device_id,
            start_date=start_date,
            end_date=end_date,
            base_output_dir=base_output_dir
        )
        all_summary_data.extend(device_summary)

    print(f"\n{'='*60}")
    print("📦 ALL DEVICES PROCESSED")
    print(f"{'='*60}")

    if all_summary_data:
        combined_df  = pd.DataFrame(all_summary_data)
        combined_df  = combined_df[["Device_ID", "Date", "-1", "0", "1", "2", "3", "4", "5", "Total"]]
        combined_csv = os.path.join(base_output_dir, "ALL_DEVICES_network_summary.csv")
        combined_df.to_csv(combined_csv, index=False, sep="\t")

        print(f"\n✅ Saved combined summary:\n{combined_csv}")
        print("\n📋 Combined Summary Preview:")
        print(combined_df.to_string(index=False))
    else:
        print("⚠️ No data available across all devices for the selected date range.")

    print("\n✅ Completed multi-device analysis.")