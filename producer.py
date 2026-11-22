import argparse
import json
import math
import random
import time
from datetime import datetime, timedelta, timezone

# Optional import so --mode file works even without kafka-python installed locally
try:
    from kafka import KafkaProducer
except ImportError:
    KafkaProducer = None

VEHICLE_TYPES = ["BIKE", "EBIKE", "SCOOTER"]
VEHICLE_WEIGHTS = [0.40, 0.35, 0.25]
FAULTY_VEHICLE_ID = "V-SC-9999"

def load_stations(filepath="stations.json"):
    """Load stations.json and index them by city and zone_type."""
    stations_by_city = {}
    all_stations = {}

    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            st = json.loads(line)
            all_stations[st["station_id"]] = st
            city = st["city"]
            if city not in stations_by_city:
                stations_by_city[city] = {"all": [], "by_zone": {}}
            stations_by_city[city]["all"].append(st)
            z = st["zone_type"]
            stations_by_city[city]["by_zone"].setdefault(z, []).append(st)

    return all_stations, stations_by_city


def haversine_km(st1, st2):
    """Calculate realistic distance in km between two stations."""
    if st1["station_id"] == st2["station_id"]:
        return round(random.uniform(0.8, 2.5), 2)
    R = 6371.0
    lat1, lon1 = math.radians(st1["latitude"]), math.radians(st1["longitude"])
    lat2, lon2 = math.radians(st2["latitude"]), math.radians(st2["longitude"])
    dlat, dlon = lat2 - lat1, lon2 - lon1
    a = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    dist = 2 * R * math.asin(math.sqrt(a))

    # Multiply by 1.25 road-winding factor, minimum 0.6 km
    return round(max(0.6, dist * 1.25), 2)


def format_iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


class TripSimulator:
    def __init__(self, all_stations, stations_by_city):
        self.all_stations = all_stations
        self.stations_by_city = stations_by_city
        self.cities = list(stations_by_city.keys())
        self.city_weights = [len(stations_by_city[c]["all"]) for c in self.cities]
        self.trip_counter = 1
        self.marrakech_loop = ["S-MAR-002", "S-MAR-003", "S-MAR-004"]
        self.loop_step = 0
        self.last_user_session = None  # (user_id, city, last_station_id, last_time)

    def _pick_vehicle(self):
        # 1.5% chance to emit the chronically faulty vehicle
        if random.random() < 0.015:
            return FAULTY_VEHICLE_ID, "SCOOTER", random.randint(10, 45)

        v_type = random.choices(VEHICLE_TYPES, weights=VEHICLE_WEIGHTS, k=1)[0]
        prefix = {"BIKE": "BK", "EBIKE": "EB", "SCOOTER": "SC"}[v_type]
        v_id = f"V-{prefix}-{random.randint(1, 2500):04d}"
        battery = None if v_type == "BIKE" else random.randint(12, 100)
        return v_id, v_type, battery

    def _pick_route(self, hour):
        """Select (city, start_station, end_station) embedding commuter, loop, and draining scenarios."""
        scenario_roll = random.random()

        # Scenario A (6%): Marrakech Tourist Loop A -> B -> C -> A
        if scenario_roll < 0.06 and "Marrakech" in self.stations_by_city:
            src_id = self.marrakech_loop[self.loop_step % 3]
            dst_id = self.marrakech_loop[(self.loop_step + 1) % 3]
            self.loop_step += 1
            return "Marrakech", self.all_stations[src_id], self.all_stations[dst_id]

        # Scenario B (5%): Casablanca Draining "Source" Station (S-CAS-002)
        if scenario_roll < 0.11 and "S-CAS-002" in self.all_stations:
            src = self.all_stations["S-CAS-002"]
            candidates = [s for s in self.stations_by_city["Casablanca"]["all"] if s["station_id"] != "S-CAS-002"]
            dst = random.choice(candidates)
            return "Casablanca", src, dst

        # Pick city proportional to station count
        city = random.choices(self.cities, weights=self.city_weights, k=1)[0]
        city_data = self.stations_by_city[city]

        # Never let a random trip end at S-CAS-002 so it strictly drains
        valid_dst_pool = [s for s in city_data["all"] if s["station_id"] != "S-CAS-002"]

        # Scenario C: Morning Commute (07:00-09:59) -> résidentiel to centre d'affaires
        if 7 <= hour <= 9 and random.random() < 0.55:
            res_list = city_data["by_zone"].get("résidentiel", city_data["all"])
            biz_list = [s for s in city_data["by_zone"].get("centre d'affaires", valid_dst_pool) if s["station_id"] != "S-CAS-002"]
            src = random.choice(res_list)
            dst = random.choice(biz_list or valid_dst_pool)
            return city, src, dst

        # Scenario D: Evening Commute (17:00-19:59) -> centre d'affaires to résidentiel
        if 17 <= hour <= 19 and random.random() < 0.55:
            biz_list = city_data["by_zone"].get("centre d'affaires", city_data["all"])
            res_list = [s for s in city_data["by_zone"].get("résidentiel", valid_dst_pool) if s["station_id"] != "S-CAS-002"]
            src = random.choice(biz_list)
            dst = random.choice(res_list or valid_dst_pool)
            return city, src, dst

        # Standard Trip (with 3% self-loop / round-trip on same station)
        src = random.choice(city_data["all"])
        if random.random() < 0.03 and src["station_id"] != "S-CAS-002":
            dst = src
        else:
            dst = random.choice(valid_dst_pool)
        return city, src, dst

    def generate_trip_events(self, base_time):
        """Generate a coherent lifecycle of events for one trip (1 to 3 events)."""
        trip_id = f"T-{self.trip_counter:08d}"
        self.trip_counter += 1

        # 20% chance to chain a consecutive trip for the same user within 1-3 minutes (for session_window)
        if self.last_user_session and random.random() < 0.20:
            user_id, city, prev_station_id, prev_time = self.last_user_session
            base_time = prev_time + timedelta(seconds=random.randint(60, 180))
            src = self.all_stations[prev_station_id]
            valid_dst = [s for s in self.stations_by_city[city]["all"] if s["station_id"] != "S-CAS-002"]
            dst = random.choice(valid_dst)
        else:
            user_id = f"U-{random.randint(10000, 35000)}"
            city, src, dst = self._pick_route(base_time.hour)

        vehicle_id, vehicle_type, battery_pct = self._pick_vehicle()

        # Apply ~5% late event delay (11 to 15 mins late -> exceeds 10-min watermark in Part 4)
        is_late = random.random() < 0.05
        event_clock = base_time - timedelta(minutes=random.randint(11, 15)) if is_late else base_time

        events = []

        def make_event(status, ts, end_st=None, dur=None, dist=None, price=None, bat=battery_pct):
            return {
                "trip_id": trip_id,
                "user_id": user_id,
                "vehicle_id": vehicle_id,
                "vehicle_type": vehicle_type,
                "start_station": src["station_id"],
                "end_station": end_st,
                "city": city,
                "status": status,
                "duration_s": dur,
                "distance_km": dist,
                "battery_pct": bat,
                "price_mad": price,
                "event_time": format_iso(ts),
            }

        # Determine trip outcome
        if vehicle_id == FAULTY_VEHICLE_ID and random.random() < 0.70:
            outcome = "FAULT_REPORTED"
        else:
            outcome = random.choices(
                ["ENDED", "CANCELLED", "FAULT_REPORTED"],
                weights=[0.84, 0.11, 0.05],
                k=1,
            )[0]

        # Step 1: RESERVED
        t_res = event_clock
        events.append(make_event("RESERVED", t_res))

        if outcome == "CANCELLED":
            t_can = t_res + timedelta(seconds=random.randint(30, 180))
            events.append(make_event("CANCELLED", t_can))
            self.last_user_session = None
            return events

        # Step 2: UNLOCKED
        t_unl = t_res + timedelta(seconds=random.randint(20, 120))
        events.append(make_event("UNLOCKED", t_unl))

        if outcome == "FAULT_REPORTED":
            t_flt = t_unl + timedelta(seconds=random.randint(45, 300))
            events.append(make_event("FAULT_REPORTED", t_flt))
            self.last_user_session = None
            return events

        # Step 3: ENDED (populate end_station, duration_s, distance_km, price_mad)
        distance_km = haversine_km(src, dst)
        # Speed ~ 12 to 18 km/h -> duration in seconds
        speed_kmh = random.uniform(12.0, 18.0)
        duration_s = int(max(180, (distance_km / speed_kmh) * 3600 + random.randint(-60, 240)))

        # Pricing in MAD: unlock fee + per-minute rate
        rate_per_min = {"BIKE": 0.50, "EBIKE": 0.85, "SCOOTER": 1.00}[vehicle_type]
        unlock_fee = {"BIKE": 2.0, "EBIKE": 3.0, "SCOOTER": 3.0}[vehicle_type]
        price_mad = round(unlock_fee + (duration_s / 60.0) * rate_per_min, 2)

        end_battery = None
        if battery_pct is not None:
            drain = max(1, int(distance_km * 2.5))
            end_battery = max(1, battery_pct - drain)

        t_end = t_unl + timedelta(seconds=duration_s)
        events.append(
            make_event(
                "ENDED",
                t_end,
                end_st=dst["station_id"],
                dur=duration_s,
                dist=distance_km,
                price=price_mad,
                bat=end_battery,
            )
        )

        # Save user context for potential chained session
        self.last_user_session = (user_id, city, dst["station_id"], t_end)
        return events


def inject_duplicates(events):
    """Add ~2% exact duplicate events (same trip_id and status)."""
    output = []
    for ev in events:
        output.append(ev)
        if random.random() < 0.02:
            output.append(dict(ev))
    return output


def run_file_mode(simulator, total_events, output_file):
    print(f"Generating {total_events} historical events into {output_file}...")
    # Spread historical data across 7 days with realistic morning/day/evening hour weights
    hours = list(range(24))
    hour_weights = [
        1, 1, 1, 1, 1, 2,
        5, 14, 18, 14,
        8, 8, 9, 9, 8, 8, 9,
        15, 18, 14,
        8, 5, 3, 2
    ]

    base_day = datetime(2026, 11, 15, 0, 0, 0, tzinfo=timezone.utc)
    written = 0

    with open(output_file, "w", encoding="utf-8") as f:
        while written < total_events:
            day_offset = random.randint(0, 6)
            hour = random.choices(hours, weights=hour_weights, k=1)[0]
            minute = random.randint(0, 59)
            second = random.randint(0, 59)
            sim_time = base_day + timedelta(days=day_offset, hours=hour, minutes=minute, seconds=second)

            batch = inject_duplicates(simulator.generate_trip_events(sim_time))
            for ev in batch:
                if written >= total_events:
                    break
                f.write(json.dumps(ev, ensure_ascii=False) + "\n")
                written += 1

    print(f"Done! Wrote {written} events to {output_file}.")


def run_kafka_mode(simulator, rate, bootstrap_servers, topic):
    if KafkaProducer is None:
        raise RuntimeError("kafka-python is not installed. Run: pip install kafka-python")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )

    print(f"Streaming ~{rate} events/sec to Kafka topic '{topic}' at {bootstrap_servers} (Ctrl+C to stop)...")
    interval = 1.0 / max(1, rate)
    sent_total = 0

    try:
        while True:
            now = datetime.now(timezone.utc)
            batch = inject_duplicates(simulator.generate_trip_events(now))
            for ev in batch:
                producer.send(topic, key=ev["trip_id"], value=ev)
                sent_total += 1
                if sent_total % (rate * 5) == 0:
                    print(f"[{format_iso(datetime.now(timezone.utc))}] Sent {sent_total} events (latest: {ev['trip_id']} {ev['status']} - {ev['city']})")
                time.sleep(interval)
    except KeyboardInterrupt:
        print(f"\nStopping producer. Total events sent: {sent_total}")
    finally:
        producer.flush()
        producer.close()


def main():
    parser = argparse.ArgumentParser(description="Pedali.ma Trip Event Generator")
    parser.add_argument("--mode", choices=["file", "kafka"], required=True, help="Execution mode: file or kafka")
    parser.add_argument("--n", type=int, default=50000, help="Number of events to generate in file mode")
    parser.add_argument("--output", type=str, default="trips_history.jsonl", help="Output file path in file mode")
    parser.add_argument("--rate", type=int, default=20, help="Target events per second in kafka mode")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", type=str, default="trips", help="Kafka topic name")
    parser.add_argument("--stations", type=str, default="stations.json", help="Path to stations.json")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")

    args = parser.parse_args()
    random.seed(args.seed)

    all_stations, stations_by_city = load_stations(args.stations)
    simulator = TripSimulator(all_stations, stations_by_city)

    if args.mode == "file":
        run_file_mode(simulator, args.n, args.output)
    else:
        run_kafka_mode(simulator, args.rate, args.bootstrap_servers, args.topic)


if __name__ == "__main__":
    main()