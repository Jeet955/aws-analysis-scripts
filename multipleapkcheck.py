import boto3
import pandas as pd
from datetime import datetime
from boto3.dynamodb.conditions import Key
import os
from dotenv import load_dotenv
import matplotlib.pyplot as plt
import warnings
warnings.filterwarnings('ignore')

# ============================================================================
# CONFIGURATION SECTION - Modify these values as needed
# ============================================================================

# Category threshold settings (in seconds)
WHITELISTING_THRESHOLD = 15      # Records within 15s are "Whitelisting"
SLEEP_MODE_THRESHOLD = 300       # Records after 300s gap are "Sleep Mode"

# Plot settings
PLOT_DPI = 300                   # Resolution of saved plots
PLOT_FIGURE_SIZE = (14, 7)       # Width x Height in inches

# Table names (change if your DynamoDB tables have different names)
FCW_TABLE_NAME = "fcw-warnings"
IGNITION_TABLE_NAME = "mqtt_non_warning"

# ============================================================================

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
    """Extract timestamp from sort key (format: %Y-%m-%d:%H:%M:%S)."""
    try:
        if not sort_key or "#" not in sort_key:
            return None
        parts = sort_key.split("#")
        if len(parts) >= 2:
            return datetime.strptime(parts[1], "%Y-%m-%d:%H:%M:%S")
    except Exception as e:
        print(f"⚠ Failed to parse sort key '{sort_key}': {e}")
    return None


def query_dynamodb(device_id, start_time_str, end_time_str, table_name, partition_key, sort_key):
    """Generic DynamoDB query loader."""
    table = dynamodb.Table(table_name)
    start_sort_key = f"0#{start_time_str}#000"
    end_sort_key   = f"0#{end_time_str}#999"

    all_items = []
    response = table.query(
        KeyConditionExpression=Key(partition_key).eq(device_id) &
                               Key(sort_key).between(start_sort_key, end_sort_key),
        ScanIndexForward=True
    )
    all_items.extend(response.get('Items', []))

    while 'LastEvaluatedKey' in response:
        response = table.query(
            KeyConditionExpression=Key(partition_key).eq(device_id) &
                                   Key(sort_key).between(start_sort_key, end_sort_key),
            ExclusiveStartKey=response['LastEvaluatedKey'],
            ScanIndexForward=True
        )
        all_items.extend(response.get('Items', []))

    return pd.DataFrame(all_items)


# ---------------- LOADERS ----------------
def load_fcw_warnings_from_dynamodb(device_id, start_time_str, end_time_str, table_name=None):
    if table_name is None:
        table_name = FCW_TABLE_NAME
        
    df = query_dynamodb(device_id, start_time_str, end_time_str, table_name,
                        partition_key="device_id", sort_key="warningSortKey")

    print(f"Number of records fetched from {table_name}: {len(df)}")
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


def load_ignition_from_dynamodb(device_id, start_time_str, end_time_str, table_name=None):
    if table_name is None:
        table_name = IGNITION_TABLE_NAME
        
    df = query_dynamodb(device_id, start_time_str, end_time_str, table_name,
                        partition_key="deviceId", sort_key="warningSortKey")

    print(f"Number of records fetched from {table_name}: {len(df)}")
    if df.empty:
        return df

    if 'warningSortKey' not in df.columns:
        raise KeyError("❌ 'warningSortKey' missing from mqtt_non_warning data.")

    # Extract datetime from warningSortKey
    df['generated_datetime'] = df['warningSortKey'].apply(extract_timestamp_from_sortkey)

    if 'ignitionState' in df.columns:
        df['ignitionState'] = df['ignitionState'].astype(int)
    else:
        df['ignitionState'] = None

    df = df.dropna(subset=['generated_datetime'])
    return df[['generated_datetime', 'ignitionState']]


# ---------------- SAVE TO CSV ----------------
def save_to_csv(df, device_id, start_time_str, end_time_str, output_folder="output_csv"):
    os.makedirs(output_folder, exist_ok=True)

    # Define the exact columns and order you want
    columns_to_save = [
        "createdTimeAtCloud",
        "vehicleId",
        "warningSortKey",
        "gpsSpeed",
        "ignitionState_x",   # from FCW table
        "device_id",
        "generated_datetime",
        "cloud_datetime",
        "time_diff_seconds",
        "ignitionState",     # from merged ignition
        "category",
        "gpsLat",
        "gpsLong"
    ]

    # Some columns may not exist in merged_df, so filter out missing ones
    columns_to_save = [col for col in columns_to_save if col in df.columns]

    file_name = f"fcw_warnings_{device_id}_{start_time_str.replace(':', '-')}_to_{end_time_str.replace(':', '-')}.csv"
    file_path = os.path.join(output_folder, file_name)

    df.to_csv(file_path, index=False, columns=columns_to_save)
    print(f"💾 Data with selected columns saved to: {file_path}")
    return file_path


# ---------------- CATEGORY ASSIGNMENT ----------------
def categorize_records(df):
    """Categorize records with improved logic for edge cases"""
    df = df.sort_values('generated_datetime').reset_index(drop=True)
    
    # Initialize category column
    df['category'] = None

    # Compute time difference between consecutive generated_datetime
    df['prev_generated'] = df['generated_datetime'].shift(1)
    df['delta_seconds'] = (df['generated_datetime'] - df['prev_generated']).dt.total_seconds()
    
    # Apply categories with priority order using configuration thresholds
    # Priority 1: Vehicle Running (ignition on)
    df.loc[df['ignitionState'] == 1, 'category'] = 'Vehicle Running'
    
    # Priority 2: Whitelisting (ignition off, quick succession)
    df.loc[(df['ignitionState'] == 0) & (df['delta_seconds'] <= WHITELISTING_THRESHOLD), 'category'] = 'Whitelisting'
    
    # Priority 3: Sleep Mode (ignition off, long gap)
    df.loc[(df['ignitionState'] == 0) & (df['delta_seconds'] > SLEEP_MODE_THRESHOLD), 'category'] = 'Sleep Mode'
    
    # Handle uncategorized records (between thresholds) - assign as "Transition"
    df.loc[(df['ignitionState'] == 0) & (df['delta_seconds'] > WHITELISTING_THRESHOLD) & (df['delta_seconds'] <= SLEEP_MODE_THRESHOLD), 'category'] = 'Transition'
    
    # Fill first row if still NaN
    if pd.isna(df.loc[0, 'category']):
        df.loc[0, 'category'] = 'Sleep Mode' if df.loc[0, 'ignitionState'] == 0 else 'Vehicle Running'
    
    # Log category distribution
    category_dist = df['category'].value_counts()
    print(f"📋 Category Distribution:")
    for cat, count in category_dist.items():
        print(f"   • {cat}: {count} ({count/len(df)*100:.1f}%)")

    return df


# ---------------- PLOT WITH CATEGORY ----------------
def plot_time_diff_with_category(df, device_id, start_time_str, end_time_str):
    plt.figure(figsize=PLOT_FIGURE_SIZE)
    category_colors = {
        'Vehicle Running': 'green',
        'Whitelisting': 'blue',
        'Sleep Mode': 'orange',
        'Transition': 'purple'
    }

    for cat, color in category_colors.items():
        subset = df[df['category'] == cat]
        if not subset.empty:
            plt.scatter(subset['generated_datetime'], subset['time_diff_seconds'],
                        c=color, s=30, label=f"{cat} ({len(subset)})", alpha=0.7, edgecolors='black', linewidth=0.5)

    avg_delay = df['time_diff_seconds'].mean()
    plt.axhline(y=avg_delay, color='r', linestyle='--', linewidth=2, label=f'Avg Delay: {avg_delay:.2f}s')
    
    # Add median line
    median_delay = df['time_diff_seconds'].median()
    plt.axhline(y=median_delay, color='darkred', linestyle=':', linewidth=2, label=f'Median Delay: {median_delay:.2f}s')
    
    plt.title(f'Time Difference vs Generated Time - Device {device_id}', fontsize=15, fontweight='bold')
    plt.xlabel('Generated Datetime', fontsize=12)
    plt.ylabel('Time Difference (seconds)', fontsize=12)
    plt.xticks(rotation=45)
    plt.legend(loc='best', fontsize=10)
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    
    filename = f"{device_id}_{start_time_str.replace(':','-')}_{end_time_str.replace(':','-')}_categories.png"
    plt.savefig(os.path.join(device_id, filename), dpi=PLOT_DPI, bbox_inches="tight")
    plt.close()  # Close the figure to free memory
    print(f"📊 Plot saved: {filename}")


# ---------------- PROCESS SINGLE DEVICE ----------------
def process_device(device_id, start_time_str, end_time_str):
    """Process a single device ID and return statistics"""
    try:
        os.makedirs(device_id, exist_ok=True)

        # Load FCW warnings
        fcw_df = load_fcw_warnings_from_dynamodb(device_id, start_time_str, end_time_str)
        print(f"✅ Loaded {len(fcw_df)} records from fcw-warnings.")

        # Load Ignition data
        ign_df = load_ignition_from_dynamodb(device_id, start_time_str, end_time_str)
        print(f"✅ Loaded {len(ign_df)} records from mqtt_non_warning.")

        if not fcw_df.empty:
            # Merge ignition state into FCW
            if not ign_df.empty:
                merged_df = pd.merge_asof(
                    fcw_df.sort_values('generated_datetime'),
                    ign_df.sort_values('generated_datetime'),
                    on='generated_datetime',
                    direction='backward'
                )
            else:
                merged_df = fcw_df.copy()
                merged_df['ignitionState'] = None

            # Ensure ignitionState column exists
            if 'ignitionState_y' in merged_df.columns:
                merged_df['ignitionState'] = merged_df['ignitionState_y']
                merged_df.drop(columns=['ignitionState_y'], inplace=True)
            elif 'ignitionState' not in merged_df.columns:
                merged_df['ignitionState'] = None

            # Categorize records
            merged_df = categorize_records(merged_df)

            # Compute stats
            average_delay = merged_df['time_diff_seconds'].mean()
            variance_delay = merged_df['time_diff_seconds'].var()
            std_dev = merged_df['time_diff_seconds'].std()
            median_delay = merged_df['time_diff_seconds'].median()
            min_delay = merged_df['time_diff_seconds'].min()
            max_delay = merged_df['time_diff_seconds'].max()
            
            # Category counts
            category_counts = merged_df['category'].value_counts().to_dict()

            print(f"📊 Average time_diff_seconds: {average_delay:.2f} seconds")
            print(f"📈 Variance of time_diff_seconds: {variance_delay:.2f}")
            print(f"📉 Std Dev: {std_dev:.2f}s | Median: {median_delay:.2f}s")
            print(f"📏 Range: {min_delay:.2f}s - {max_delay:.2f}s")

            # Save CSV
            csv_filepath = save_to_csv(merged_df, device_id, start_time_str, end_time_str, output_folder=device_id)

            # Plot with categories
            plot_time_diff_with_category(merged_df, device_id, start_time_str, end_time_str)
            
            print(f"✅ Successfully processed device {device_id}")
            
            # Return statistics dictionary
            return {
                'success': True,
                'device_id': device_id,
                'total_records': len(merged_df),
                'avg_delay': average_delay,
                'median_delay': median_delay,
                'std_dev': std_dev,
                'variance': variance_delay,
                'min_delay': min_delay,
                'max_delay': max_delay,
                'category_counts': category_counts
            }
        else:
            print(f"⚠️ No FCW data found for device {device_id}")
            return {'success': False, 'device_id': device_id, 'error': 'No data'}
            
    except Exception as e:
        print(f"❌ Error processing device {device_id}: {str(e)}")
        import traceback
        traceback.print_exc()
        return {'success': False, 'device_id': device_id, 'error': str(e)}


# ---------------- SUMMARY REPORT GENERATION ----------------
def generate_summary_report(results, start_time_str, end_time_str, output_folder="summary_report"):
    """Generate a comprehensive summary report across all devices"""
    os.makedirs(output_folder, exist_ok=True)
    
    successful_results = [r for r in results if r['success']]
    
    if not successful_results:
        print("⚠️ No successful results to generate summary report")
        return
    
    # Create summary DataFrame
    summary_data = []
    for result in successful_results:
        summary_data.append({
            'Device ID': result['device_id'],
            'Total Records': result['total_records'],
            'Avg Delay (s)': round(result['avg_delay'], 2),
            'Median Delay (s)': round(result['median_delay'], 2),
            'Std Dev (s)': round(result['std_dev'], 2),
            'Min Delay (s)': round(result['min_delay'], 2),
            'Max Delay (s)': round(result['max_delay'], 2),
            'Vehicle Running': result['category_counts'].get('Vehicle Running', 0),
            'Whitelisting': result['category_counts'].get('Whitelisting', 0),
            'Sleep Mode': result['category_counts'].get('Sleep Mode', 0)
        })
    
    summary_df = pd.DataFrame(summary_data)
    
    # Save summary CSV
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    summary_file = os.path.join(output_folder, f"summary_report_{timestamp}.csv")
    summary_df.to_csv(summary_file, index=False)
    print(f"\n💾 Summary report saved to: {summary_file}")
    
    # Create comparison plot
    create_comparison_plots(summary_df, output_folder, timestamp)
    
    return summary_df


def create_comparison_plots(summary_df, output_folder, timestamp):
    """Create comparison visualizations across all devices"""
    
    # Plot 1: Average Delay Comparison
    fig, axes = plt.subplots(2, 2, figsize=(16, 12))
    
    # Subplot 1: Average Delay by Device
    ax1 = axes[0, 0]
    summary_df.plot(x='Device ID', y='Avg Delay (s)', kind='bar', ax=ax1, color='steelblue', legend=False)
    ax1.set_title('Average Delay by Device', fontsize=14, fontweight='bold')
    ax1.set_xlabel('Device ID', fontsize=11)
    ax1.set_ylabel('Average Delay (seconds)', fontsize=11)
    ax1.tick_params(axis='x', rotation=45)
    ax1.grid(True, alpha=0.3)
    
    # Add mean line
    mean_delay = summary_df['Avg Delay (s)'].mean()
    ax1.axhline(y=mean_delay, color='red', linestyle='--', linewidth=2, label=f'Overall Mean: {mean_delay:.2f}s')
    ax1.legend()
    
    # Subplot 2: Category Distribution
    ax2 = axes[0, 1]
    category_totals = summary_df[['Vehicle Running', 'Whitelisting', 'Sleep Mode']].sum()
    colors = ['green', 'blue', 'orange']
    ax2.pie(category_totals, labels=category_totals.index, autopct='%1.1f%%', colors=colors, startangle=90)
    ax2.set_title('Overall Category Distribution', fontsize=14, fontweight='bold')
    
    # Subplot 3: Total Records by Device
    ax3 = axes[1, 0]
    summary_df.plot(x='Device ID', y='Total Records', kind='bar', ax=ax3, color='coral', legend=False)
    ax3.set_title('Total FCW Records by Device', fontsize=14, fontweight='bold')
    ax3.set_xlabel('Device ID', fontsize=11)
    ax3.set_ylabel('Number of Records', fontsize=11)
    ax3.tick_params(axis='x', rotation=45)
    ax3.grid(True, alpha=0.3)
    
    # Subplot 4: Delay Statistics Box Plot
    ax4 = axes[1, 1]
    delay_data = [summary_df['Avg Delay (s)'], summary_df['Median Delay (s)']]
    bp = ax4.boxplot(delay_data, labels=['Average Delay', 'Median Delay'], patch_artist=True)
    for patch, color in zip(bp['boxes'], ['lightblue', 'lightgreen']):
        patch.set_facecolor(color)
    ax4.set_title('Delay Statistics Distribution', fontsize=14, fontweight='bold')
    ax4.set_ylabel('Delay (seconds)', fontsize=11)
    ax4.grid(True, alpha=0.3)
    
    plt.tight_layout()
    comparison_file = os.path.join(output_folder, f"comparison_plots_{timestamp}.png")
    plt.savefig(comparison_file, dpi=300, bbox_inches='tight')
    plt.close()
    print(f"📊 Comparison plots saved to: {comparison_file}")


# ---------------- MAIN EXECUTION ----------------
if __name__ == "__main__":
    # Paste your device IDs here (one per line, copied from Excel)
    device_ids_string = """346430127694
346430125573
346430133791
346430121127
346430119907
346430126993
346430120780
346430127835
346430127595
346430118453
346430119352
346430128544
346430133346
346430124352
346430124808
346430129740
346430120699
346430123859
346430124857
346430124063
346430119303
346430118180
346430121622
346430127645
346430118602
346430122497
346430120921
346430122877
346430119022
346430121176
346430130409
346430130821
346430119824
346430128767
346430121069
346430124683
346430125714
346430125714"""

    # Time range for analysis
    start_time_str = "2026-01-20:14:26:00"
    end_time_str   = "2026-01-30:20:26:00"

    # Parse device IDs from the multi-line string
    device_ids = [line.strip() for line in device_ids_string.strip().split('\n') if line.strip()]
    
    # Remove duplicates (optional - comment out if you want to keep duplicates)
    device_ids = list(dict.fromkeys(device_ids))  # Preserves order while removing duplicates
    
    print(f"\n{'='*70}")
    print(f"Starting analysis for {len(device_ids)} device(s)")
    print(f"Time range: {start_time_str} to {end_time_str}")
    print(f"{'='*70}\n")

    # Track results
    results = []
    start_time = datetime.now()

    # Process each device
    for idx, device_id in enumerate(device_ids, 1):
        print(f"\n{'='*70}")
        print(f"Processing Device {idx}/{len(device_ids)}: {device_id}")
        print(f"{'='*70}")
        
        result = process_device(device_id, start_time_str, end_time_str)
        results.append(result)

    # Calculate processing time
    end_time = datetime.now()
    processing_time = (end_time - start_time).total_seconds()

    # Generate summary report
    print(f"\n{'='*70}")
    print(f"GENERATING SUMMARY REPORT")
    print(f"{'='*70}")
    
    summary_df = generate_summary_report(results, start_time_str, end_time_str)

    # Final Summary
    successful = [r for r in results if r['success']]
    failed = [r for r in results if not r['success']]
    
    print(f"\n{'='*70}")
    print(f"PROCESSING COMPLETE")
    print(f"{'='*70}")
    print(f"⏱️  Total processing time: {processing_time:.2f} seconds")
    print(f"✅ Successfully processed: {len(successful)} device(s)")
    print(f"❌ Failed: {len(failed)} device(s)")
    
    if successful and summary_df is not None:
        print(f"\n📊 Overall Statistics:")
        print(f"   • Total Records: {summary_df['Total Records'].sum()}")
        print(f"   • Average Delay (All Devices): {summary_df['Avg Delay (s)'].mean():.2f}s")
        print(f"   • Best Performing Device: {summary_df.loc[summary_df['Avg Delay (s)'].idxmin(), 'Device ID']} ({summary_df['Avg Delay (s)'].min():.2f}s)")
        print(f"   • Worst Performing Device: {summary_df.loc[summary_df['Avg Delay (s)'].idxmax(), 'Device ID']} ({summary_df['Avg Delay (s)'].max():.2f}s)")
    
    if failed:
        print(f"\n❌ Failed devices:")
        for r in failed:
            print(f"   • {r['device_id']}: {r.get('error', 'Unknown error')}")
    
    print(f"\n{'='*70}\n")