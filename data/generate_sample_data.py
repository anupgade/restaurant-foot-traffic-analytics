"""
Generates synthetic input CSVs for the foot-traffic-to-order-conversion
and holiday-anomaly-detection Glue jobs.

Usage:
    python data/generate_sample_data.py --out-dir ./sample_data --days 120

Produces:
    stores.csv            - store master data (id, region, location_type)
    foot_traffic.csv       - daily visits per store/daypart
    pos_transactions.csv   - daily orders/revenue per store/daypart
    holiday_calendar.csv   - holiday dates with type and applicable region
"""
import argparse
import csv
import random
from datetime import date, timedelta

DAYPARTS = ["breakfast", "lunch", "dinner", "late_night"]
REGIONS = ["downtown", "suburban", "airport", "campus"]
LOCATION_TYPES = {
    "downtown": "downtown",
    "suburban": "suburban",
    "airport": "airport",
    "campus": "campus",
}

# (name, month, day, holiday_type)
HOLIDAYS = [
    ("New Year's Day", 1, 1, "federal"),
    ("Independence Day", 7, 4, "federal_fireworks"),
    ("Thanksgiving", 11, 27, "federal_family"),
    ("Christmas Day", 12, 25, "federal_family"),
    ("Local Street Festival", 9, 15, "local_event"),
]

# Per-region, per-holiday-type traffic multiplier vs. a normal day.
# This is the "ground truth" the anomaly job is expected to rediscover
# from the data; a couple of stores are deliberately seeded off-pattern
# below so the anomaly detector has something real to flag.
HOLIDAY_MULTIPLIER = {
    ("downtown", "federal_fireworks"): 0.6,   # office workers leave downtown
    ("suburban", "federal_fireworks"): 1.8,   # near fireworks/BBQs
    ("airport", "federal_fireworks"): 1.1,
    ("campus", "federal_fireworks"): 0.5,     # campus empty in summer
    ("downtown", "federal_family"): 0.4,
    ("suburban", "federal_family"): 0.7,
    ("airport", "federal_family"): 1.6,       # holiday travel
    ("campus", "federal_family"): 0.3,
    ("downtown", "federal"): 0.5,
    ("suburban", "federal"): 0.9,
    ("airport", "federal"): 1.2,
    ("campus", "federal"): 0.4,
    ("downtown", "local_event"): 1.0,
    ("suburban", "local_event"): 1.0,
    ("airport", "local_event"): 1.0,
    ("campus", "local_event"): 1.0,
}

BASE_VISITS = {"breakfast": 80, "lunch": 150, "dinner": 130, "late_night": 40}
BASE_CONVERSION = {"breakfast": 0.55, "lunch": 0.60, "dinner": 0.58, "late_night": 0.45}

STORES = [
    {"store_id": "S001", "store_name": "Downtown Flagship", "region": "downtown", "city": "Chicago", "state": "IL"},
    {"store_id": "S002", "store_name": "Downtown Plaza", "region": "downtown", "city": "Chicago", "state": "IL"},
    {"store_id": "S003", "store_name": "Suburban Crossing", "region": "suburban", "city": "Naperville", "state": "IL"},
    {"store_id": "S004", "store_name": "Suburban Mall", "region": "suburban", "city": "Schaumburg", "state": "IL"},
    {"store_id": "S005", "store_name": "Airport Terminal 2", "region": "airport", "city": "Chicago", "state": "IL"},
    {"store_id": "S006", "store_name": "Campus Union", "region": "campus", "city": "Champaign", "state": "IL"},
    # S007 deliberately runs a persistent service problem: healthy traffic,
    # weak conversion. This is the "operational issue" case the conversion
    # job is meant to surface.
    {"store_id": "S007", "store_name": "Downtown Understaffed", "region": "downtown", "city": "Chicago", "state": "IL"},
]

# Stores with a conversion penalty baked in (simulate slow service / staffing gap)
CONVERSION_PENALTY = {"S007": 0.45}  # multiplies the normal conversion rate

# Stores that break from the regional holiday pattern (closures / local events),
# so the anomaly job has genuine anomalies to find beyond the seeded regional norm.
STORE_HOLIDAY_OVERRIDE = {
    ("S003", "Independence Day"): 0.1,   # store closed for renovation
    ("S002", "Local Street Festival"): 3.0,  # unexpected local event boost
}


def daterange(start: date, end: date):
    for n in range((end - start).days + 1):
        yield start + timedelta(days=n)


def holiday_lookup(day: date):
    for name, month, dom, htype in HOLIDAYS:
        if day.month == month and day.day == dom:
            return name, htype
    return None, None


def gen(out_dir: str, days: int, seed: int = 42):
    random.seed(seed)
    import os
    os.makedirs(out_dir, exist_ok=True)

    end = date(2026, 7, 31)
    start = end - timedelta(days=days - 1)

    with open(f"{out_dir}/stores.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["store_id", "store_name", "region", "city", "state"])
        w.writeheader()
        w.writerows(STORES)

    with open(f"{out_dir}/holiday_calendar.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["date", "holiday_name", "holiday_type"])
        w.writeheader()
        for d in daterange(start, end):
            name, htype = holiday_lookup(d)
            if name:
                w.writerow({"date": d.isoformat(), "holiday_name": name, "holiday_type": htype})

    traffic_rows = []
    pos_rows = []

    for store in STORES:
        region = store["region"]
        for d in daterange(start, end):
            holiday_name, holiday_type = holiday_lookup(d)
            for daypart in DAYPARTS:
                base = BASE_VISITS[daypart] * random.uniform(0.85, 1.15)

                mult = 1.0
                if holiday_type:
                    mult = HOLIDAY_MULTIPLIER.get((region, holiday_type), 1.0)
                    override = STORE_HOLIDAY_OVERRIDE.get((store["store_id"], holiday_name))
                    if override is not None:
                        mult = override

                visits = max(0, round(base * mult))

                conversion = BASE_CONVERSION[daypart] * random.uniform(0.9, 1.1)
                conversion *= CONVERSION_PENALTY.get(store["store_id"], 1.0)
                conversion = min(conversion, 0.95)
                orders = max(0, round(visits * conversion))
                revenue = round(orders * random.uniform(9.5, 14.0), 2)

                traffic_rows.append({
                    "store_id": store["store_id"], "region": region,
                    "visit_date": d.isoformat(), "daypart": daypart, "visit_count": visits,
                })
                pos_rows.append({
                    "store_id": store["store_id"], "region": region,
                    "transaction_date": d.isoformat(), "daypart": daypart,
                    "order_count": orders, "revenue": revenue,
                })

    with open(f"{out_dir}/foot_traffic.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["store_id", "region", "visit_date", "daypart", "visit_count"])
        w.writeheader()
        w.writerows(traffic_rows)

    with open(f"{out_dir}/pos_transactions.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["store_id", "region", "transaction_date", "daypart", "order_count", "revenue"])
        w.writeheader()
        w.writerows(pos_rows)

    print(f"Wrote {len(traffic_rows)} foot-traffic rows and {len(pos_rows)} POS rows to {out_dir}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out-dir", default="sample_data")
    parser.add_argument("--days", type=int, default=120)
    args = parser.parse_args()
    gen(args.out_dir, args.days)
