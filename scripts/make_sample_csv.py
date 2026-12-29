
import csv
import random
from datetime import date, timedelta
from pathlib import Path


GOOD_ROWS = 100_000
BAD_ROWS = 1_000

CITIES = [
    "Chennai",
    "Coimbatore",
    "Madurai",
    "Salem",
    "Trichy",
    "Erode",
]

PAYMENT_METHODS = ["UPI", "CARD", "CASH", "NET_BANKING"]

OUTPUT_DIR = Path("sample_data")


def generate_good_row(order_id):
    order_date = date(2026, 1, 1) + timedelta(
        days=random.randint(0, 357)
    )

    return {
        "order_id": order_id,
        "customer_id": random.randint(1, 10_000),
        "city": random.choice(CITIES),
        "amount": round(random.uniform(100, 10_000), 2),
        "order_date": order_date.isoformat(),
        "payment_method": random.choice(PAYMENT_METHODS),
    }


def generate_bad_rows():
    bad_rows = []

    bad_rows.append({
        "order_id": "ABC",
        "customer_id": 101,
        "city": "Chennai",
        "amount": 500,
        "order_date": "2026-05-10",
        "payment_method": "UPI",
    })

    bad_rows.append({
        "order_id": 100002,
        "customer_id": 102,
        "city": "",
        "amount": 600,
        "order_date": "2026-05-11",
        "payment_method": "CARD",
    })

    bad_rows.append({
        "order_id": 100003,
        "customer_id": 103,
        "city": "Salem",
        "amount": -500,
        "order_date": "2026-05-12",
        "payment_method": "CASH",
    })

    bad_rows.append({
        "order_id": 100004,
        "customer_id": 104,
        "city": "Erode",
        "amount": 700,
        "order_date": "2025-13-40",
        "payment_method": "UPI",
    })

    bad_rows.append({
        "order_id": "",
        "customer_id": 105,
        "city": "Madurai",
        "amount": 800,
        "order_date": "2026-05-13",
        "payment_method": "CARD",
    })

    for i in range(5, BAD_ROWS):
        row = generate_good_row(100_000 + i + 1)
        row["order_id"] = "" if i % 2 == 0 else "ABC"
        bad_rows.append(row)

    return bad_rows


def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    file_date = date.today().isoformat()
    output_file = OUTPUT_DIR / f"orders_{file_date}.csv"

    columns = [
        "order_id",
        "customer_id",
        "city",
        "amount",
        "order_date",
        "payment_method",
    ]

    with output_file.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=columns)
        writer.writeheader()

        for order_id in range(1, GOOD_ROWS + 1):
            writer.writerow(generate_good_row(order_id))

        for row in generate_bad_rows():
            writer.writerow(row)

    print(f"CSV created: {output_file}")
    print(f"Good rows: {GOOD_ROWS}")
    print(f"Bad rows: {BAD_ROWS}")
    print(f"Total rows: {GOOD_ROWS + BAD_ROWS}")


if __name__ == "__main__":
    main()
