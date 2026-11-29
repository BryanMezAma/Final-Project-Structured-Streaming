import argparse
import json
import math
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

HOURLY_RATE = 20.0
ACELERATION = 10   # 1 real second = 10 minutes in simulation

parser = argparse.ArgumentParser()
parser.add_argument("--broker", default="localhost:9092")
parser.add_argument("--topic", default="parking-events")
args = parser.parse_args()

parking = {
    "EST-01": ("Plaza Andares", 20),
    "EST-02": ("Punto Sur", 15),
    "EST-03": ("Aeropuerto GDL", 30),
    "EST-04": ("La Perla", 25),

}
destination = ["Plaza Andares", "Aeropuerto", "Hospital", "Estadio Akron",
            "Centro Histórico", "Expo Guadalajara", "ITESO", "Cinepolis",
            "Plaza del Sol", "Hotel Riu", "La Vaka", "Casino"]
models = ["Nissan Versa", "VW Jetta", "Toyota Corolla", "Mazda 3",
           "Chevrolet Aveo", "Kia Rio", "Tesla Model 3", "Honda Civic",
           "Ford Focus", "Hyundai Elantra"]
names = ["Ana Santos", "Luis Perez", "Maria Ramirez", "Carlos Ruiz",
           "Karina Torres", "Lucia Caminos", "Larry KaBirria", "Pedro Pascal",
           "Charles Xavier", "Logan Paul", "Jason Duval"]
l = "ABCDEFGHJKLMNPRSTUVWXYZ"

cars = []
for i in range(40):
    plate = "".join(random.choices(l, k=3)) + "-" + str(random.randint(100, 999)) + "-" + random.choice(l)
    cars.append({"license_plate": plate,
                  "model": random.choice(models),
                  "owner": random.choice(names)})

space = []
for est_id in parking:
    capacity = parking[est_id][1]
    for i in range(capacity):
        zone = "ABCDEF"[i // 5]
        type_space = random.choices(["regular", "electric", "disabity"], [70, 20, 10])[0]
        space.append({"parking_id": est_id,
                        "space_id": f"{est_id}-{zone}{i % 5 + 1}",
                        "zone": zone,
                        "type_space": type_space})

productor = KafkaProducer(
    bootstrap_servers=args.broker,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

parked = {}   
occupied = []       

try:
    while True:
        now = time.time()

        license_plate_exit = None
        for license_plate in parked:
            if now >= parked[license_plate]["comes_out_at"]:
                license_plate_exit = license_plate
                break

        if license_plate_exit is not None:
            visit_ = parked.pop(license_plate_exit)
            occupied.remove(visit_["space"]["space_id"])
            typ = "EXIT"
        elif random.random() < 0.8:
            free = [c for c in space if c["space_id"] not in occupied]
            free_cars = [a for a in cars if a["license_plate"] not in parked]
            if len(free) == 0 or len(free_cars) == 0:
                time.sleep(0.3)
                continue
            car = random.choice(free_cars)
            space_ = random.choice(free)
            visit_ = {"visit_id": str(uuid.uuid4()),
                      "car": car,
                      "space": space_,
                      "destination": random.choice(destination),
                      "min_place": random.choice([30, 60, 90, 120, 180]),
                      "entry": now,
                      "comes_out_at": now + random.uniform(15, 60)}
            parked[car["license_plate"]] = visit_
            occupied.append(visit_["space"]["space_id"])
            typ = "ENTRY"
        else:
            time.sleep(0.3)
            continue

        est_id = visit_["space"]["parking_id"]
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": typ,
            "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "visit_id": visit_["visit_id"],
            "license_plate": visit_["car"]["license_plate"],
            "model": visit_["car"]["model"],
            "owner": visit_["car"]["owner"],
            "parking_id": est_id,
            "parking_name": parking[est_id][0],
            "total_capacity": parking[est_id][1],
            "space_id": visit_["space"]["space_id"],
            "zone": visit_["space"]["zone"],
            "type_space": visit_["space"]["type_space"],
            "destination": visit_["destination"],
            "estimated_minutes_return": visit_["min_place"],
        }
        if typ == "EXIT":
            minutes = max(1, int((time.time() - visit_["entry"]) * ACELERATION))
            event["minutes"] = minutes
            event["total_cost"] = math.ceil(minutes / 60) * HOURLY_RATE
            event["payment_type"] = random.choice(["card", "cash", "app"])

        productor.send(args.topic, key=event["license_plate"], value=event)
        print(event["event_type"], event["license_plate"], event["space_id"])
        time.sleep(random.uniform(0.3, 1.0))

finally:
    productor.flush()
    productor.close()