import json
import random

# Set seed for reproducibility across your team
random.seed(42)

CITIES = {
    "Casablanca": {
        "code": "CAS",
        "count": 120,
        "lat": 33.5731,
        "lon": -7.5898,
        "districts": ["Maârif", "Anfa", "Sidi Maarouf", "Casa-Port", "Ain Diab", "Bourgogne", "Hay Hassani", "Californie"],
        "main_station_name": "Gare Casa-Voyageurs"
    },
    "Rabat": {
        "code": "RAB",
        "count": 100,
        "lat": 34.0209,
        "lon": -6.8416,
        "districts": ["Agdal", "Hassan", "Hay Riad", "Souissi", "Océan", "Akkari", "Yacoub El Mansour"],
        "main_station_name": "Gare Rabat-Ville"
    },
    "Marrakech": {
        "code": "MAR",
        "count": 100,
        "lat": 31.6295,
        "lon": -7.9811,
        "districts": ["Guéliz", "Hivernage", "Médina", "Agdal", "Semlalia", "Palmeraie", "M'hamid"],
        "main_station_name": "Gare ONCF Marrakech"
    },
    "Tanger": {
        "code": "TNG",
        "count": 80,
        "lat": 35.7595,
        "lon": -5.8340,
        "districts": ["Malabata", "Centre-Ville", "Iberia", "Marshan", "Boukhalef", "Beni Makada", "Tanger Med Zone"],
        "main_station_name": "Gare Tanger-Ville"
    }
}

ZONE_TYPES = ["gare", "université", "plage", "centre d'affaires", "résidentiel", "tourisme"]
CAPACITIES = [15, 20, 25, 30, 40]

def generate_stations():
    stations = []

    for city, info in CITIES.items():
        code = info["code"]
        for i in range(1, info["count"] + 1):
            station_id = f"S-{code}-{i:03d}"
            district = random.choice(info["districts"])
            zone_type = random.choice(ZONE_TYPES)
            capacity = random.choice(CAPACITIES)
            name = f"Station {district} #{i}"

            # 1. Anchor Main Train Stations (ID #001 in each city) for GraphX ShortestPaths (Part 6)
            if i == 1:
                name = info["main_station_name"]
                zone_type = "gare"
                capacity = 40

            # 2. Anchor Marrakech Tourist Loop A -> B -> C -> A (Part 6)
            elif city == "Marrakech" and i in [2, 3, 4]:
                loop_names = {
                    2: ("Place Jemaa el-Fna", "tourisme", "Médina"),
                    3: ("Jardin Majorelle", "tourisme", "Guéliz"),
                    4: ("Koutoubia / Hivernage", "tourisme", "Hivernage")
                }
                name, zone_type, district = loop_names[i]
                capacity = 30

            # 3. Anchor Draining "Source" Station in Casablanca (Part 6)
            elif city == "Casablanca" and i == 2:
                name = "Résidence Al Qods (Station Source)"
                zone_type = "résidentiel"
                district = "Sidi Maarouf"
                capacity = 35

            # Slight coordinate jitter around city center (~5-7 km radius)
            lat = round(info["lat"] + random.uniform(-0.045, 0.045), 6)
            lon = round(info["lon"] + random.uniform(-0.045, 0.045), 6)

            stations.append({
                "station_id": station_id,
                "name": name,
                "city": city,
                "district": district,
                "zone_type": zone_type,
                "capacity": capacity,
                "latitude": lat,
                "longitude": lon
            })

    # Write as JSON Lines (1 JSON object per line) so Spark reads it natively without multiLine=True
    with open("stations.json", "w", encoding="utf-8") as f:
        for st in stations:
            f.write(json.dumps(st, ensure_ascii=False) + "\n")

    print(f"Successfully generated {len(stations)} stations in stations.json")

if __name__ == "__main__":
    generate_stations()
