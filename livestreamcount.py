import boto3
from boto3.dynamodb.conditions import Key
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv

dynamodb = boto3.resource("dynamodb", region_name="ap-south-1")

table = dynamodb.Table("live_stream_settings")


device_ids = device_ids = ["346430014132","346430133213","346430134286","346430133544","346430134260"
]


start_date = "2026-02-25"
end_date = "2026-03-16"


def get_views(device_id):

    total_views = 0

    response = table.query(
        KeyConditionExpression=
        Key("deviceId").eq(device_id) &
        Key("insertedDate").between(start_date, end_date)
    )

    items = response.get("Items", [])

    for item in items:

        views = item.get("numberOfUserViews", 0)

        if isinstance(views, Decimal):
            views = int(views)

        total_views += views

    return device_id, total_views


results = []
grand_total = 0


with ThreadPoolExecutor(max_workers=20) as executor:

    futures = [executor.submit(get_views, d) for d in device_ids]

    for f in as_completed(futures):

        device, total = f.result()

        print(device, "->", total)

        results.append([device, total])

        grand_total += total


print("\nTOTAL =", grand_total)


# ✅ save to CSV

with open("views_report.csv", "w", newline="") as f:

    writer = csv.writer(f)

    writer.writerow(["deviceId", "totalViews"])

    writer.writerows(results)

    writer.writerow([])
    writer.writerow(["TOTAL", grand_total])


print("Saved to views_report.csv")