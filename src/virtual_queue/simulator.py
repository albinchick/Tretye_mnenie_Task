"""Generate one-second straight-line trips and fair round-robin station queues."""
import json
import os
import random
import time
from math import ceil

from kafka import KafkaProducer

from .config import SETTINGS, Point
from .engine import distance_m


def interpolate(a: Point, b: Point, fraction: float) -> Point:
    """Point a fraction of the way along the straight route from a to b."""
    return Point(a.lat + (b.lat - a.lat) * fraction,
                 a.lon + (b.lon - a.lon) * fraction)


def build_schedule() -> dict[str, tuple[int, int, int]]:
    """Map each truck to its place in a repeating station rotation and cycle."""
    schedule = {}
    for station_id, station in SETTINGS.stations.items():
        trucks = sorted(uid for uid, home in SETTINGS.units.items() if home == station_id)
        trip_seconds = 2 * distance_m(station, SETTINGS.dump) / SETTINGS.speed_mps
        # A truck must be back before its next slot. Normally 10 * 230 s is much longer.
        cycle_seconds = ceil(max(len(trucks) * SETTINGS.occupation_seconds,
                                 SETTINGS.occupation_seconds + trip_seconds + 2))
        travel_back = max(0.0, distance_m(station, SETTINGS.dump) / SETTINGS.speed_mps - 6)
        first_start = ceil(travel_back + 2)
        for place, uid in enumerate(trucks):
            schedule[uid] = (place, first_start, cycle_seconds)
    return schedule


def position_at(uid: str, second: int, place: int, first_start: int,
                cycle_seconds: int) -> tuple[Point, float]:
    """Return a truck's position and speed at a simulation second."""
    station = SETTINGS.stations[SETTINGS.units[uid]]
    dump = SETTINGS.dump
    route_length = distance_m(station, dump)
    service_point = interpolate(station, dump, 40 / route_length)
    maneuver_end = interpolate(station, dump, 49 / route_length)
    waiting_point = interpolate(dump, station, 1 - 60 / route_length)
    travel_out = distance_m(maneuver_end, dump) / SETTINGS.speed_mps
    travel_back = distance_m(dump, waiting_point) / SETTINGS.speed_mps
    first_slot = first_start + place * SETTINGS.occupation_seconds

    if second < first_slot:
        # Before its first appointment, a truck starts at the dump and approaches
        # the station in time to wait 60 m outside its 50 m geofence.
        depart = max(0, first_slot - travel_back - 2)
        if second < depart:
            return dump, 0.0
        if second < depart + travel_back:
            fraction = (second - depart) / max(1, travel_back)
            return interpolate(dump, waiting_point, fraction), 36.0
        if second < first_slot - 2:
            return waiting_point, 0.0
        fraction = (second - (first_slot - 2)) / 2
        return interpolate(waiting_point, service_point, fraction), 36.0

    cycle_number = int((second - first_slot) // cycle_seconds)
    slot = first_slot + cycle_number * cycle_seconds
    phase = second - slot

    if phase < SETTINGS.service_seconds:
        return service_point, 0.0
    if phase < SETTINGS.occupation_seconds:
        fraction = (phase - SETTINGS.service_seconds) / SETTINGS.maneuver_seconds
        return interpolate(service_point, maneuver_end, fraction), 1.08

    phase -= SETTINGS.occupation_seconds
    if phase < travel_out:
        return interpolate(maneuver_end, dump, phase / travel_out), 36.0
    phase -= travel_out
    if phase < travel_back:
        return interpolate(dump, waiting_point, phase / travel_back), 36.0
    phase -= travel_back
    if phase < cycle_seconds - SETTINGS.occupation_seconds - travel_out - travel_back - 2:
        return waiting_point, 0.0
    fraction = min(1.0, (phase - (cycle_seconds - SETTINGS.occupation_seconds - travel_out - travel_back - 2)) / 2)
    return interpolate(waiting_point, service_point, fraction), 36.0


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        key_serializer=lambda value: value.encode(),
        value_serializer=lambda value: json.dumps(value).encode(),
        acks="all", retries=10,
    )
    pace = float(os.getenv("SIMULATION_SPEED", "10"))
    if pace <= 0:
        raise ValueError("SIMULATION_SPEED must be positive")

    schedule = build_schedule()
    start_ts = int(time.time())
    random.seed(7)
    history = {uid: [] for uid in SETTINGS.units}
    second = 0
    try:
        while True:
            event_ts = start_ts + second
            for uid, (place, first_start, cycle_seconds) in schedule.items():
                point, speed = position_at(uid, second, place, first_start, cycle_seconds)
                event = {"unit_uuid": uid, "ts": event_ts, "lat": point.lat,
                         "lon": point.lon, "speed_kmh": speed}
                producer.send("telemetry.v1", key=uid, value=event)
                if random.random() < 0.002:
                    producer.send("telemetry.v1", key=uid, value=event)  # duplicate
                if history[uid] and random.random() < 0.002:
                    producer.send("telemetry.v1", key=uid,
                                  value=random.choice(history[uid][-60:]))  # late by up to 60 s
                history[uid].append(event)
                if len(history[uid]) > 60:
                    history[uid].pop(0)
            producer.flush()
            second += 1
            time.sleep(1 / pace)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
