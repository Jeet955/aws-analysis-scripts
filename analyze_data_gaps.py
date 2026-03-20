import pandas as pd
import re
from datetime import datetime, timedelta

# ---------- CONFIGURATION ----------
HEALTH_FILE = "health_data.csv"
WARNING_FILE = "warning_data.csv"
LOG_FILE = "device_log.txt"
OUTPUT_FILE = "final_missing_data_report.csv"
AUDIT_LOG_FILE = "full_on_windows_audit_report.csv"

# ---------- STEP 1: LOAD PACKETS ----------
def load_packet_data(filepath):
    df = pd.read_csv(filepath)
    df['timestamp_str'] = df['warningSortKey'].str.extract(r'#(.*?)#')[0]
    df['timestamp_str'] = df['timestamp_str'].str.replace(r'(\d{4}-\d{2}-\d{2}):', r'\1 ', regex=True)
    df['timestamp'] = pd.to_datetime(df['timestamp_str'], format="%Y-%m-%d %H:%M:%S", errors='coerce')
    return df.dropna(subset=['timestamp'])[['timestamp']]

# ---------- STEP 2: PARSE DEVICE LOGS ----------
def parse_device_logs(filepath):
    with open(filepath, "r") as file:
        lines = file.readlines()

    timestamp_pattern = re.compile(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})")
    ignition_pattern = re.compile(r"Ignition State: (\d)")
    reboot_keywords = ["Start Time", "MainActivity", "NovusApplication"]

    log_entries = []
    for line in lines:
        timestamp_match = timestamp_pattern.search(line)
        ignition_match = ignition_pattern.search(line)
        reboot = any(k in line for k in reboot_keywords)

        if timestamp_match:
            timestamp = datetime.strptime(timestamp_match.group(1), "%Y-%m-%d %H:%M:%S")
            entry = {
                'timestamp': timestamp,
                'ignition': int(ignition_match.group(1)) if ignition_match else None,
                'reboot': reboot,
                'raw': line.strip()
            }
            log_entries.append(entry)

    return pd.DataFrame(log_entries)

# ---------- STEP 3: FIND DEVICE ON WINDOWS WITH NO PACKETS ----------
def detect_device_on_missing_packets(log_df, packet_df):
    log_df = log_df.sort_values('timestamp').reset_index(drop=True)
    packet_times = packet_df['timestamp']

    results = []
    audit_log = []
    active_start = None
    total_windows = 0

    for idx, row in log_df.iterrows():
        if row['ignition'] == 1 and active_start is None:
            active_start = row['timestamp']
        elif row['ignition'] == 0 and active_start:
            active_end = row['timestamp']
            total_windows += 1

            packets_in_window = packet_times[(packet_times >= active_start) & (packet_times <= active_end)]
            reboot_detected = log_df[(log_df['timestamp'] >= active_start) & (log_df['timestamp'] <= active_end)]['reboot'].any()
            ignition_off_detected = log_df[(log_df['timestamp'] >= active_start) & (log_df['timestamp'] <= active_end)]['ignition'].eq(0).any()

            missing = packets_in_window.empty and not reboot_detected and not ignition_off_detected
            reason = 'Device ON but not reporting' if missing else 'Reported or Expected (Reboot/Off)'

            audit_log.append({
                'device_on_start': active_start,
                'device_on_end': active_end,
                'duration_sec': (active_end - active_start).total_seconds(),
                'reboot_detected': reboot_detected,
                'ignition_off_detected': ignition_off_detected,
                'packet_count': len(packets_in_window),
                'reason': reason
            })

            if missing:
                results.append({
                    'device_on_start': active_start,
                    'device_on_end': active_end,
                    'duration_sec': (active_end - active_start).total_seconds(),
                    'reboot_detected': reboot_detected,
                    'reason': reason
                })

            active_start = None

    print(f"🔍 Total ON windows evaluated: {total_windows}")
    print(f"⚠️  Missing packet windows found: {len(results)}")

    pd.DataFrame(audit_log).to_csv(AUDIT_LOG_FILE, index=False)
    print(f"📋 Full audit log saved to: {AUDIT_LOG_FILE}")

    return pd.DataFrame(results)

# ---------- MAIN EXECUTION ----------
if __name__ == "__main__":
    health_df = load_packet_data(HEALTH_FILE)
    warning_df = load_packet_data(WARNING_FILE)
    all_packets = pd.concat([health_df, warning_df]).drop_duplicates().sort_values('timestamp').reset_index(drop=True)

    log_df = parse_device_logs(LOG_FILE)
    final_report = detect_device_on_missing_packets(log_df, all_packets)

    final_report.to_csv(OUTPUT_FILE, index=False)
    print(f"✅ Final analysis saved to: {OUTPUT_FILE}")

