import csv
from pathlib import Path

DATA_DIR = Path("/opt/spark/data")

files = [
    "customers.csv",
    "products.csv",
    "orders.csv",
    "changes.csv",
]

for filename in files:
    file_path = DATA_DIR / filename

    with open(file_path, mode="r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        rows = list(reader)

    print(f"{filename}: {len(rows)} records")
    print(f"Columns: {reader.fieldnames}")
    print("-" * 50)


