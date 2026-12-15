import argparse, json, os, random, time
from datetime import datetime, timedelta, timezone

CITIES = {
    "Casablanca": ("CAS", 33.5731, -7.5898),
    "Rabat":      ("RAB", 34.0209, -6.8416),
    "Marrakech":  ("MAR", 31.6295, -7.9811),
    "Tanger":     ("TAN", 35.7595, -5.8340),
    "Fes":        ("FES", 34.0181, -5.0078),
    "Agadir":     ("AGA", 30.4278, -9.5981),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "italien", "asiatique", "healthy"]
STATUSES   = ["CREATED", "PICKED_UP", "DELIVERED", "CANCELLED"]
WEIGHTS    = [0.20, 0.20, 0.50, 0.10]

DATA_DIR = os.path.dirname(os.path.abspath(__file__))
RESTAURANTS_FILE = os.path.join(DATA_DIR, "restaurants.json")


def get_restaurants():
    if os.path.exists(RESTAURANTS_FILE):
        with open(RESTAURANTS_FILE, encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]

    rng = random.Random(42)
    cities = list(CITIES.keys())
    rows = []
    for i in range(1, 201):
        city = cities[(i - 1) % len(cities)]
        _, lat, lon = CITIES[city]
        cat = CATEGORIES[(i - 1) % len(CATEGORIES)]
        rows.append({
            "restaurant_id": f"R-{i:03d}",
            "name": f"{cat.capitalize()} House {i:03d}",
            "city": city,
            "category": cat,
            "latitude": round(lat + rng.uniform(-0.05, 0.05), 5),
            "longitude": round(lon + rng.uniform(-0.05, 0.05), 5),
        })

    with open(RESTAURANTS_FILE, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    print(f"Created {len(rows)} restaurants -> {RESTAURANTS_FILE}")
    return rows


def build_order(seq, restaurants, now_utc):
    r = random.choice(restaurants)
    city = r["city"]
    code = CITIES[city][0]

    # ~5% late events (5 to 15 minutes behind)
    event_time = now_utc
    if random.random() < 0.05:
        event_time = now_utc - timedelta(minutes=random.uniform(5, 15))

    return {
        "order_id":      f"ORD-{seq:07d}",
        "restaurant_id": r["restaurant_id"],
        "customer_id":   f"C-{random.randint(1, 15000):05d}",
        "city":          city,
        "status":        random.choices(STATUSES, weights=WEIGHTS, k=1)[0],
        "amount_mad":    round(random.uniform(35.0, 320.0), 2),
        "items_count":   random.randint(1, 6),
        "distance_km":   round(random.uniform(0.5, 12.0), 2),
        "courier_id":    f"L-{code}-{random.randint(1, 25):02d}",
        "event_time":    event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def generate_file(n, output_path, restaurants):
    recent, seq = [], 1
    start = datetime(2026, 11, 15, 8, 0, 0, tzinfo=timezone.utc)
    with open(output_path, "w", encoding="utf-8") as f:
        for _ in range(n):
            # ~2% duplicates (same order_id and status)
            if recent and random.random() < 0.02:
                ev = random.choice(recent)
            else:
                ev = build_order(seq, restaurants, start + timedelta(seconds=seq * 10))
                recent = (recent + [ev])[-200:]
                seq += 1
            f.write(json.dumps(ev) + "\n")
    print(f"Generated {n} orders -> {output_path}")


def stream_kafka(rate, topic, bootstrap, restaurants):
    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    recent, seq, sent = [], 1, 0
    print(f"Sending {rate} events/sec to topic '{topic}' (Ctrl+C to stop)...")
    try:
        while True:
            t0 = time.time()
            if recent and random.random() < 0.02:
                ev = random.choice(recent)
            else:
                ev = build_order(seq, restaurants, datetime.now(timezone.utc))
                recent = (recent + [ev])[-200:]
                seq += 1
            producer.send(topic, key=ev["city"], value=ev)
            sent += 1
            if sent % (rate * 5) == 0:
                producer.flush()
                print(f"Sent {sent} | {ev['order_id']} | {ev['city']} | {ev['status']} | {ev['event_time']}")
            wait = (1.0 / max(rate, 1)) - (time.time() - t0)
            if wait > 0:
                time.sleep(wait)
    except KeyboardInterrupt:
        producer.flush()
        producer.close()
        print(f"Stopped after {sent} events.")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000)
    p.add_argument("--rate", type=int, default=20)
    p.add_argument("--topic", default="orders")
    p.add_argument("--bootstrap-server", default="kafka:9092")
    p.add_argument("--output", default=os.path.join(DATA_DIR, "orders_history.jsonl"))
    args = p.parse_args()

    restaurants = get_restaurants()
    if args.mode == "file":
        generate_file(args.n, args.output, restaurants)
    else:
        stream_kafka(args.rate, args.topic, args.bootstrap_server, restaurants)