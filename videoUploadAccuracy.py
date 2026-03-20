#!/usr/bin/env python3
"""
check_video_availability.py
HIGH-SPEED VERSION - Optimized for processing 20,000+ rows
"""

import os
import time
import re
import requests
import pandas as pd
from bs4 import BeautifulSoup
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

# ---------- CONFIG ----------
EXCEL_FILE = "videos.csv"  # Change this to your Excel filename
OUTPUT_FILE = "video_availability_results.xlsx"

# PERFORMANCE SETTINGS
MAX_WORKERS = 25  # Increased from 10 to 50 for faster processing
DELAY = 0.5  # Removed delay for maximum speed
TIMEOUT = 12  # Reduced timeout from 12 to 8 seconds
CHUNK_SIZE = 500  # Save progress every 1000 rows

# Thread-safe print lock
print_lock = Lock()

def safe_print(msg):
    with print_lock:
        print(msg)

# ---------- SESSION POOL (Reuse connections) ----------
session = requests.Session()
session.headers.update({
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
})

# Connection pooling for better performance
adapter = requests.adapters.HTTPAdapter(
    pool_connections=MAX_WORKERS,
    pool_maxsize=MAX_WORKERS * 2,
    max_retries=1
)
session.mount('http://', adapter)
session.mount('https://', adapter)

# ---------- SAFE URL FETCH ----------
def fetch_page(url):
    """Fetch webpage content from URL"""
    if not isinstance(url, str):
        raise ValueError("Invalid URL")

    url = url.strip()
    # Fix common URL formatting issues
    if url.startswith("https:") and not url.startswith("https://"):
        url = url.replace("https:", "https://", 1)
    if url.startswith("http:") and not url.startswith("http://"):
        url = url.replace("http:", "http://", 1)

    r = session.get(url, timeout=TIMEOUT)
    r.raise_for_status()
    return r.text, r.url

# ---------- HTML PARSER ----------
def find_video_from_html(html, base_url):
    """Find video or snapshot in HTML"""
    soup = BeautifulSoup(html, "html.parser")
    snapshot_found = False
    video_found = False

    # Check for images (snapshots)
    for img in soup.find_all("img"):
        src = img.get("src", "")
        if any(x in src.lower() for x in [".jpg", ".png", "snapshot"]):
            snapshot_found = True
            break

    # Check for video tags
    v = soup.find("video")
    if v:
        s = v.get("src") or (v.find("source") and v.find("source").get("src"))
        if s:
            video_found = True

    # Check for .mp4 links in HTML
    if not video_found:
        m = re.findall(r'(https?://[^"\']+\.mp4)', html, re.I)
        if m:
            video_found = True

    return snapshot_found, video_found

# ---------- PROCESS SINGLE ROW ----------
def process_row(row_data):
    """Process a single row to check video availability"""
    i, row, url_col, total_rows = row_data
    
    # Reduced logging frequency for speed (log every 100 rows)
    if (i + 1) % 100 == 0:
        safe_print(f"[{i+1}/{total_rows}] Processing...")
    
    # No delay for maximum speed
    if DELAY > 0:
        time.sleep(DELAY)

    media_available = "Not Available"
    media_type = "None"

    try:
        html, base = fetch_page(row[url_col])
        snapshot_found, video_found = find_video_from_html(html, base)
        
        if video_found:
            media_available = "Available"
            media_type = "Video"
        elif snapshot_found:
            media_available = "Available"
            media_type = "Snapshot"
        
    except requests.exceptions.Timeout:
        media_available = "Error"
        media_type = "Timeout"
    except requests.exceptions.ConnectionError:
        media_available = "Error"
        media_type = "Connection Error"
    except Exception as e:
        media_available = "Error"
        media_type = str(e)[:50]  # First 50 chars of error

    result = {
        "Media_Available": media_available,
        "Media_Type": media_type
    }
    
    return i, result

# ---------- MAIN ----------
def main():
    # Read CSV/Excel file from current directory
    if not os.path.exists(EXCEL_FILE):
        print(f"❌ Error: '{EXCEL_FILE}' not found in current directory")
        print(f"Current directory: {os.getcwd()}")
        return
    
    # Try to read file (supports both CSV and Excel)
    try:
        if EXCEL_FILE.endswith('.csv'):
            df = pd.read_csv(EXCEL_FILE)
        else:
            df = pd.read_excel(EXCEL_FILE)
    except Exception as e:
        print(f"❌ Error reading file: {e}")
        return

    print(f"✓ Loaded {len(df)} rows from {EXCEL_FILE}")

    # Find URL column (looks for column containing http URLs)
    url_col = None
    for c in df.columns:
        if df[c].astype(str).str.contains("http").any():
            url_col = c
            break
    
    if url_col is None:
        print("❌ Error: No column with URLs found")
        return
    
    print(f"✓ Using URL column: '{url_col}'")

    total_rows = len(df)
    
    # Prepare row data for parallel processing
    row_data_list = [
        (i, row, url_col, total_rows)
        for i, row in df.iterrows()
    ]

    # Dictionary to store results (index -> result)
    results_dict = {}

    print(f"\n🚀 HIGH-SPEED MODE: Processing with {MAX_WORKERS} workers...")
    print(f"⚡ Settings: Timeout={TIMEOUT}s, Delay={DELAY}s")
    print(f"📊 Total rows to process: {total_rows:,}\n")
    
    start_time = time.time()
    last_checkpoint = 0

    # Process rows in parallel
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # Submit all tasks
        future_to_index = {
            executor.submit(process_row, row_data): row_data[0]
            for row_data in row_data_list
        }

        # Collect results as they complete
        completed = 0
        for future in as_completed(future_to_index):
            idx = future_to_index[future]
            try:
                row_idx, result = future.result()
                results_dict[row_idx] = result
                completed += 1
                
                # Progress update every 500 rows
                if completed % 500 == 0:
                    elapsed = time.time() - start_time
                    rate = completed / elapsed
                    remaining = (total_rows - completed) / rate if rate > 0 else 0
                    print(f"Progress: {completed:,}/{total_rows:,} ({completed/total_rows*100:.1f}%) "
                          f"| Speed: {rate:.1f} rows/sec | ETA: {remaining/60:.1f} min")
                
            except Exception as e:
                safe_print(f"❌ Row {idx} failed with error: {e}")
                results_dict[idx] = {
                    "Media_Available": "Error",
                    "Media_Type": str(e)[:50]
                }

    # Sort results by original index
    results = [results_dict[i] for i in range(total_rows)]

    elapsed_time = time.time() - start_time
    print(f"\n⏱ Total processing time: {elapsed_time:.2f} seconds ({elapsed_time/60:.2f} minutes)")
    print(f"⚡ Average speed: {total_rows/elapsed_time:.2f} rows/second")
    print(f"⚡ Average time per row: {elapsed_time/total_rows:.3f} seconds")

    # ---------- SAVE ----------
    print(f"\n💾 Saving results to {OUTPUT_FILE}...")
    out_df = pd.concat([df, pd.DataFrame(results)], axis=1)
    out_df.to_excel(OUTPUT_FILE, index=False)

    print(f"✅ DONE: Results saved to {OUTPUT_FILE}")
    
    # Print summary statistics
    available_count = sum(1 for r in results if r["Media_Available"] == "Available")
    video_count = sum(1 for r in results if r["Media_Type"] == "Video")
    snapshot_count = sum(1 for r in results if r["Media_Type"] == "Snapshot")
    not_available_count = sum(1 for r in results if r["Media_Available"] == "Not Available")
    error_count = sum(1 for r in results if r["Media_Available"] == "Error")
    timeout_count = sum(1 for r in results if r["Media_Type"] == "Timeout")
    
    print(f"\n📊 FINAL SUMMARY:")
    print(f"   Total rows processed: {total_rows:,}")
    print(f"   ✓ Media available: {available_count:,} ({available_count/total_rows*100:.1f}%)")
    print(f"      - Videos: {video_count:,}")
    print(f"      - Snapshots: {snapshot_count:,}")
    print(f"   ✗ Not available: {not_available_count:,} ({not_available_count/total_rows*100:.1f}%)")
    print(f"   ⚠ Errors: {error_count:,} ({error_count/total_rows*100:.1f}%)")
    print(f"      - Timeouts: {timeout_count:,}")

if __name__ == "__main__":
    main()