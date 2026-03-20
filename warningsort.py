import pandas as pd

# Load data
df = pd.read_csv("results (13).csv")  # <- Make sure this file exists in the same directory

# Extract and clean datetime from 'warningSortKey'
df['warningSortKey_clean'] = df['warningSortKey'].str.extract(r'#(.*?)#')
df['warningSortKey_clean'] = df['warningSortKey_clean'].str.replace(r'(\d{4}-\d{2}-\d{2}):', r'\1 ', regex=True)
df['warningSortKey_clean'] = pd.to_datetime(df['warningSortKey_clean'], format='%Y-%m-%d %H:%M:%S', errors='coerce')

# Sort by cleaned datetime
df_sorted = df.sort_values(by='warningSortKey_clean').reset_index(drop=True)

# Create a previous timestamp column
df_sorted['prev_time'] = df_sorted['warningSortKey_clean'].shift(1)

# Calculate time difference
df_sorted['time_diff'] = (df_sorted['warningSortKey_clean'] - df_sorted['prev_time']).dt.total_seconds()

# Filter rows with gap >= 10 seconds
gaps = df_sorted[df_sorted['time_diff'] >= 10]

# Save to Excel
gaps[['prev_time', 'warningSortKey', 'warningSortKey_clean', 'time_diff']].to_excel("time_gaps_10s_or_more.xlsx", index=False)
print("✅ File saved as: time_gaps_10s_or_more.xlsx")

