import csv
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta

import boto3
import requests
from boto3.dynamodb.conditions import Key
from dotenv import load_dotenv

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
load_dotenv()

BASE_URL       = "https://backend.novusomnifleet.com/live-stream"
CSV_FILE       = "vehicles.csv"
HEALTH_CSV     = "results__7_.csv"
RETRY_INTERVAL = 5
MAX_DURATION   = 300
MAX_WORKERS    = int(os.getenv("MAX_WORKERS", 50))
AUTH_TOKEN     = os.getenv("AUTH_TOKEN")
RESULT_FILE    = "Output.csv"
DYNAMO_TABLE   = "mqtt_health_packet"
AWS_REGION     = os.getenv("AWS_REGION", "ap-south-1")

ACTIVE_STATUSES = {"RUNNING", "IDLE"}

# All known sort key prefixes — one query per prefix with time range
# This avoids fetching all 200k+ records
SORT_KEY_PREFIXES = [
    "0",   # generic packet
    "1",   # signal variant
    "500", "501", "502", "503", "504", "505", "506",
    "507", "508", "509", "510", "511", "512", "513",
    "514", "515", "516", "517", "518", "519", "520",
    "521", "522", "523", "524", "525", "526", "527", "528",
]

# How far before/after last_update to search (minutes)
# Wider window = better match but more records fetched
SEARCH_WINDOW_MINUTES = 5

HEADERS = {
    "Accept": "application/json",
    "Authorization": f"Bearer {AUTH_TOKEN}",
}

if not AUTH_TOKEN:
    raise SystemExit("❌ AUTH_TOKEN not found in .env")

print_lock = threading.Lock()

NETWORK_TYPE_MAP = {
    -1: "Unknown",
     0: "3G",
     1: "Wifi",
     2: "Wired",
     3: "4G",
     4: "5G",
     5: "2G"
}

# ─────────────────────────────────────────────
# SORT KEY HELPERS
# Format: PREFIX#YYYY-MM-DD:HH:MM:SS#SUFFIX
# Timestamp is ALWAYS parts[1]
# ─────────────────────────────────────────────
def get_sortkey_time(sort_key: str) -> datetime | None:
    try:
        return datetime.strptime(sort_key.split("#")[1], "%Y-%m-%d:%H:%M:%S")
    except Exception:
        return None


def make_sort_key(prefix: str, dt: datetime) -> str:
    """Build a sort key string for range queries."""
    return f"{prefix}#{dt.strftime('%Y-%m-%d:%H:%M:%S')}#"


# ─────────────────────────────────────────────
# CLOSEST RECORD PICKER
# ─────────────────────────────────────────────
def pick_closest_record(items: list, last_update: datetime) -> dict:
    best_item      = None
    best_delta     = None
    best_is_before = False

    for item in items:
        record_dt = get_sortkey_time(item.get("warningSortKey", ""))
        if record_dt is None:
            continue

        diff      = (last_update - record_dt).total_seconds()
        is_before = diff >= 0
        abs_diff  = abs(diff)

        if best_item is None:
            best_item      = item
            best_delta     = abs_diff
            best_is_before = is_before
        elif is_before and not best_is_before:
            best_item      = item
            best_delta     = abs_diff
            best_is_before = True
        elif is_before == best_is_before and abs_diff < best_delta:
            best_item  = item
            best_delta = abs_diff

    return best_item or (items[0] if items else {})


# ─────────────────────────────────────────────
# HEALTH DATA — LOCAL CSV (preferred) or DYNAMODB
# ─────────────────────────────────────────────
def load_health_index_from_csv(path: str) -> dict:
    """deviceId → list of ALL records for closest-match search."""
    index: dict = {}
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            device_id = row.get("deviceId", "").strip()
            if not device_id:
                continue
            index.setdefault(device_id, []).append(row)
    print(f"📂 Loaded local health CSV: {len(index)} device(s) indexed")
    return index


def parse_network_fields(raw_network: str, raw_signal: str) -> tuple:
    raw_network = str(raw_network).strip().lstrip("'")
    raw_signal  = str(raw_signal).strip().lstrip("'")
    try:
        network_str = NETWORK_TYPE_MAP.get(int(raw_network), f"Unknown({raw_network})")
    except (ValueError, TypeError):
        network_str = "No Data"
    signal_str = raw_signal if raw_signal not in ("", "None") else "No Data"
    return network_str, signal_str


# ── DynamoDB ─────────────────────────────────
_dynamo_table = None

def get_dynamo_table():
    global _dynamo_table
    if _dynamo_table is None:
        _dynamo_table = boto3.resource("dynamodb", region_name=AWS_REGION).Table(DYNAMO_TABLE)
    return _dynamo_table


def fetch_near_time_from_dynamo(device_id: str, last_update: datetime) -> list:
    """
    Efficient targeted fetch: query each sort key prefix with a time window
    of ±SEARCH_WINDOW_MINUTES around last_update.

    WHY this approach:
      - Full fetch = 200k+ records per device (very slow, very costly)
      - Limit=50 from one end = misses records with different prefixes
      - This: queries only the narrow time window per prefix
        e.g. prefix='527', between '527#2026-02-27:10:08:59#' and '527#2026-02-27:12:08:59#'
        → fetches only ~5-20 records per prefix = total ~100-200 records max

    Sort key string comparison works correctly within a single prefix because
    the timestamp format YYYY-MM-DD:HH:MM:SS sorts lexicographically = chronologically.
    """
    table       = get_dynamo_table()
    window_start = last_update - timedelta(minutes=SEARCH_WINDOW_MINUTES)
    window_end   = last_update + timedelta(minutes=SEARCH_WINDOW_MINUTES)
    all_items   = []

    for prefix in SORT_KEY_PREFIXES:
        sk_start = make_sort_key(prefix, window_start)
        sk_end   = make_sort_key(prefix, window_end) + "~"  # '~' sorts after all digits

        try:
            response = table.query(
                KeyConditionExpression=(
                    Key("deviceId").eq(device_id) &
                    Key("warningSortKey").between(sk_start, sk_end)
                ),
                Limit=10,   # at most 10 per prefix — plenty for a 2hr window
            )
            all_items.extend(response.get("Items", []))
        except Exception:
            # Some prefixes may not exist for this device — skip silently
            continue

    return all_items


def fetch_from_dynamo(device_id: str, last_update: datetime) -> tuple:
    """
    Fetch records near last_update time window, pick closest.
    Falls back to expanding the window if nothing found in initial range.
    Returns (network_type_str, signal_str, warning_sort_key).
    """
    try:
        items = fetch_near_time_from_dynamo(device_id, last_update)

        # If nothing found in window, fall back to just the 2 nearest records
        # (1 before and 1 after last_update) using targeted prefix queries
        if not items:
            table = get_dynamo_table()
            fallback = []
            for prefix in SORT_KEY_PREFIXES:
                sk_pivot = make_sort_key(prefix, last_update)
                # 1 record before
                try:
                    r = table.query(
                        KeyConditionExpression=(
                            Key("deviceId").eq(device_id) &
                            Key("warningSortKey").lt(sk_pivot)
                        ),
                        ScanIndexForward=False,
                        Limit=1,
                    )
                    fallback.extend(r.get("Items", []))
                except Exception:
                    pass
                # 1 record after
                try:
                    r = table.query(
                        KeyConditionExpression=(
                            Key("deviceId").eq(device_id) &
                            Key("warningSortKey").gte(sk_pivot)
                        ),
                        ScanIndexForward=True,
                        Limit=1,
                    )
                    fallback.extend(r.get("Items", []))
                except Exception:
                    pass
            items = fallback

        if not items:
            return "No Data", "No Data", "N/A"

        best        = pick_closest_record(items, last_update)
        raw_net     = best.get("networkType")
        raw_sig     = best.get("signalStrength")
        warning_key = best.get("warningSortKey", "N/A")

        net_str, sig_str = parse_network_fields(
            str(raw_net) if raw_net is not None else "",
            str(raw_sig) if raw_sig is not None else "",
        )
        return net_str, sig_str, warning_key

    except Exception as e:
        with print_lock:
            print(f"  ⚠️  DynamoDB error for {device_id}: {e}")
        return "Error", "Error", "N/A"


# ─────────────────────────────────────────────
# VEHICLE LIST
# ─────────────────────────────────────────────
def parse_dt(raw: str) -> datetime:
    raw = raw.strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d:%H:%M:%S"):
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue
    return datetime.now()


def read_vehicles(csv_path: str) -> tuple:
    """
    vehicles.csv columns:
      0: Vehicle Reg No.
      2: Vehicle Status  (RUNNING / IDLE / STOP)
      3: Last Update Time  ← reference for DB closest-match
      5: Device Id
    """
    active  = []
    skipped = []

    with open(csv_path, newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))[1:]

    for row in rows:
        if len(row) < 6:
            continue
        vehicle_no     = row[0].strip()
        vehicle_status = row[2].strip().upper()
        last_update    = parse_dt(row[3])
        device_id      = row[5].strip()

        if not vehicle_no:
            continue

        if vehicle_status in ACTIVE_STATUSES:
            active.append((vehicle_no, device_id, vehicle_status, last_update))
        else:
            skipped.append((vehicle_no, device_id, vehicle_status, last_update))

    return active, skipped


# ─────────────────────────────────────────────
# LIVESTREAM CHECK (per vehicle)
# ─────────────────────────────────────────────
def check_vehicle(
    vehicle_no: str,
    device_id: str,
    vehicle_status: str,
    last_update: datetime,
    session: requests.Session,
    health_index,
) -> list:
    url            = f"{BASE_URL}/{vehicle_no}"
    start          = time.monotonic()
    attempts       = 0
    connected_cams = 0

    while time.monotonic() - start < MAX_DURATION:
        attempts += 1
        try:
            resp = session.get(url, headers=HEADERS, timeout=10)
            if resp.status_code == 200:
                cameras = resp.json().get("data", [])
                live    = [c for c in cameras if c.get("playBackUrl", "").strip()]
                if live:
                    connected_cams = len(live)
                    break
        except Exception as e:
            with print_lock:
                print(f"  ⚠️  {vehicle_no} attempt {attempts} error: {e}")

        time.sleep(RETRY_INTERVAL)

    duration       = int(time.monotonic() - start)
    checked_at_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    stream_status  = "CONNECTED" if connected_cams else "NOT CONNECTED"

    # ── Health lookup — closest record to Last Update Time ──
    if health_index is not None:
        records = health_index.get(device_id, [])
        if records:
            best             = pick_closest_record(records, last_update)
            network_type, signal = parse_network_fields(
                str(best.get("networkType", "")),
                str(best.get("signalStrength", "")),
            )
            warning_sort_key = best.get("warningSortKey", "N/A")
        else:
            network_type, signal, warning_sort_key = "No Data", "No Data", "N/A"
    else:
        network_type, signal, warning_sort_key = fetch_from_dynamo(device_id, last_update)

    with print_lock:
        tag = (
            f"CONNECTED ({connected_cams} cams | {attempts} attempts | {duration}s)"
            if connected_cams
            else f"NOT CONNECTED (timeout {duration}s)"
        )
        print(
            f"[{vehicle_status:<7}] {vehicle_no:<18} → {tag} | "
            f"Network: {network_type} | Signal: {signal} | "
            f"SortKey: {warning_sort_key}"
        )

    return [
        vehicle_no, device_id, vehicle_status,
        stream_status, connected_cams, attempts, duration, checked_at_str,
        network_type, signal, warning_sort_key,
    ]


# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────
def main():
    base_dir    = os.path.dirname(os.path.abspath(__file__))
    csv_path    = os.path.join(base_dir, CSV_FILE)
    health_path = os.path.join(base_dir, HEALTH_CSV)

    if not os.path.exists(csv_path):
        raise SystemExit(f"❌ {CSV_FILE} not found")

    active, skipped = read_vehicles(csv_path)

    print(f"\n📋 Vehicle summary from {CSV_FILE}:")
    print(f"   🟢 RUNNING/IDLE (will check): {len(active)}")
    print(f"   🔴 STOP/Other  (skipped):     {len(skipped)}")

    if os.path.exists(health_path):
        health_index = load_health_index_from_csv(health_path)
        print(f"✅ Using local health CSV: {HEALTH_CSV}")
    else:
        health_index = None
        print(f"☁️  {HEALTH_CSV} not found — querying DynamoDB live (region: {AWS_REGION})")
        print(f"   Search window: ±{SEARCH_WINDOW_MINUTES} min around each vehicle's Last Update Time\n")

    print(f"\n🚀 Checking {len(active)} active vehicles with {MAX_WORKERS} threads\n")

    with requests.Session() as session, ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(check_vehicle, v, d, s, t, session, health_index): i
            for i, (v, d, s, t) in enumerate(active)
        }
        ordered = [None] * len(active)
        for future in as_completed(futures):
            ordered[futures[future]] = future.result()

    checked_results = [r for r in ordered if r is not None]

    checked_at_str  = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    skipped_results = [
        [v, d, s, "SKIPPED", 0, 0, 0, checked_at_str, "N/A", "N/A", "N/A"]
        for v, d, s, t in skipped
    ]

    all_results = checked_results + skipped_results

    with open(RESULT_FILE, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "Vehicle", "Device ID", "Vehicle Status",
            "Stream Status", "Live Cameras", "Attempts", "Duration (sec)", "Checked At",
            "Network Type", "Signal Strength", "Warning Sort Key",
        ])
        writer.writerows(all_results)

    connected = sum(1 for r in checked_results if r[3] == "CONNECTED")
    print(f"\n✅ {connected}/{len(checked_results)} active vehicles connected")
    print(f"⏭️  {len(skipped_results)} STOP vehicles skipped")
    print(f"📁 Results saved to: {RESULT_FILE}")


if __name__ == "__main__":
    main()