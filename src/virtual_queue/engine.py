"""Pure-Python event-time model for virtual station queues."""
from dataclasses import dataclass
from datetime import datetime, timezone
from math import asin, cos, isfinite, radians, sin, sqrt

from .config import Point, Settings


def distance_m(a: Point, b: Point) -> float:
    lat1, lat2 = radians(a.lat), radians(b.lat)
    dlat, dlon = lat2 - lat1, radians(b.lon - a.lon)
    h = sin(dlat / 2) ** 2 + cos(lat1) * cos(lat2) * sin(dlon / 2) ** 2
    return 2 * 6_371_000 * asin(sqrt(min(1.0, h)))


def iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(round(ts), timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def seconds(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


@dataclass
class Unit:
    ts: int
    point: Point
    speed: float
    state: str                 # to_station, waiting, at_station, served, to_dump, at_dump
    target: str
    arrival_ts: int | None = None
    occupied_since: int | None = None
    decision_done: bool = False
    onboard_station: str | None = None


class QueueEngine:
    """Consumes one accepted position at a time; uses event time, never wall time."""
    def __init__(self, settings: Settings):
        self.cfg = settings
        self.units: dict[str, Unit] = {}
        self.now: int | None = None
        self.queues: dict[str, list[dict]] = {s: [] for s in settings.stations}

    def ingest(self, event: dict) -> tuple[list[dict], list[dict]]:
        uid, ts = event["unit_uuid"], event["ts"]
        if isinstance(ts, bool) or not isinstance(ts, int):
            raise ValueError("ts must be integer epoch seconds")
        if uid not in self.cfg.units:
            raise ValueError(f"unknown unit_uuid: {uid}")
        lat, lon, speed = float(event["lat"]), float(event["lon"]), float(event["speed_kmh"])
        if (ts < 0 or not all(isfinite(x) for x in (lat, lon, speed)) or
                not -90 <= lat <= 90 or not -180 <= lon <= 180 or speed < 0):
            raise ValueError("telemetry contains an invalid timestamp, coordinate, or speed")
        prev = self.units.get(uid)
        if prev and ts <= prev.ts:
            return [], []
        previous_queues = self.queues
        self.now = max(self.now or ts, ts)
        point = Point(lat, lon)
        home = self.cfg.units[uid]
        at_home = distance_m(point, self.cfg.stations[home]) < self.cfg.radius_m
        stopped = speed < self.cfg.stopped_kmh

        if prev is None:
            # The first non-station report is assumed to be heading to its assigned station.
            state = ("at_station" if at_home and stopped and
                     self._station_free_at(home, ts) <= ts else
                     "waiting" if at_home else "to_station")
            target = home
            arrival = ts if state == "waiting" else None
            occupied = ts if state == "at_station" else None
            decision_done = False
            onboard = home if state == "at_station" else None
        else:
            state, target = prev.state, prev.target
            arrival, occupied = prev.arrival_ts, prev.occupied_since
            decision_done, onboard = prev.decision_done, prev.onboard_station
            if state == "at_station":
                # Leaving the 50 m geofence ends occupancy early; the 230 s cap is applied in scheduling.
                if distance_m(point, self.cfg.stations[onboard or home]) >= self.cfg.radius_m:
                    state, occupied, onboard, target = "to_dump", None, None, home
                    decision_done = True
            elif state == "waiting":
                if distance_m(point, self.cfg.stations[target]) >= self.cfg.radius_m:
                    # The vehicle has been served and has started the next leg.
                    state, arrival, target, decision_done = "to_dump", None, home, True
            elif state == "served":
                if distance_m(point, self.cfg.stations[onboard or home]) >= self.cfg.radius_m:
                    state, target, onboard = "to_dump", home, None
            elif state == "to_dump":
                if distance_m(point, self.cfg.dump) < self.cfg.radius_m:
                    state = "at_dump"
            elif state == "at_dump":
                if distance_m(point, self.cfg.dump) >= self.cfg.radius_m:
                    state, target, decision_done = "to_station", home, False
            elif state == "to_station":
                target_station = self.cfg.stations[target]
                if distance_m(point, target_station) < self.cfg.radius_m:
                    arrival = ts
                    # The station itself is claimed only if currently free.
                    if self._station_free_at(target, ts) <= ts:
                        state, occupied, onboard = "at_station", ts, target
                    else:
                        state = "waiting"

        self.units[uid] = Unit(ts, point, speed, state, target, arrival, occupied,
                               decision_done, onboard)
        # A stale occupant's reservation expires on event time. Promote stopped
        # arrivals whose forecast service slot has begun, even if they sent no new fix.
        self._promote_waiters()
        for current in self.units.values():
            if (current.state == "at_station" and current.occupied_since is not None and
                    self.now >= current.occupied_since + self.cfg.occupation_seconds):
                current.state = "served"

        unit = self.units[uid]
        decisions: list[dict] = []
        own = self.cfg.units[uid]
        if (unit.state == "to_station" and not unit.decision_done and
                distance_m(point, self.cfg.stations[own]) < self.cfg.decision_radius_m):
            self.queues = self._build_queues()
            if self.now - ts > self.cfg.freshness_seconds:
                decision = {"unit_uuid": uid, "at": iso(self.now), "result": "rejected",
                            "reason": "stale_telemetry"}
            else:
                decision = self._decide(uid, unit)
            decisions.append(decision)
            unit.decision_done = True
            if decision["result"] == "recommended":
                unit.target = decision["to_station"]

        next_queues = self._build_queues()
        changed = [{"station_uuid": sid, "at": iso(self.now), "queue": rows}
                   for sid, rows in next_queues.items() if rows != previous_queues[sid]]
        self.queues = next_queues
        return changed, decisions

    def _station_free_at(self, station: str, now: int) -> float:
        active = [u.occupied_since + self.cfg.occupation_seconds
                  for u in self.units.values()
                  if u.state == "at_station" and u.onboard_station == station and
                  u.occupied_since is not None and u.occupied_since + self.cfg.occupation_seconds > now]
        return max(active, default=float(now))

    def _promote_waiters(self) -> None:
        schedules = self._build_queues()
        now = self.now or 0
        for sid, rows in schedules.items():
            for row in rows:
                unit = self.units[row["unit_uuid"]]
                if (unit.state == "waiting" and unit.speed < self.cfg.stopped_kmh and
                        seconds(row["service_start"]) <= now):
                    start = int(seconds(row["service_start"]))
                    unit.state = ("served" if now >= start + self.cfg.occupation_seconds
                                  else "at_station")
                    unit.occupied_since = start
                    unit.onboard_station = sid
                    unit.arrival_ts = None

    def _build_queues(self) -> dict[str, list[dict]]:
        now = self.now or 0
        candidates: dict[str, list[tuple[int, float, str, bool]]] = {sid: [] for sid in self.cfg.stations}
        for uid, u in self.units.items():
            # Active station occupation survives stale GPS until its 230 s cap.
            if u.state == "at_station" and u.occupied_since is not None:
                candidates[u.onboard_station].append((0, float(u.occupied_since), uid, True))
                continue
            if now - u.ts > self.cfg.freshness_seconds:
                continue
            if u.state == "waiting" and u.arrival_ts is not None:
                candidates[u.target].append((1, float(u.arrival_ts), uid, False))
                continue
            if u.state not in ("to_station", "to_dump"):
                continue
            dest = self.cfg.stations[u.target]
            meters = distance_m(u.point, dest)
            if u.state == "to_dump":
                meters += distance_m(u.point, self.cfg.dump) + distance_m(self.cfg.dump, dest)
            eta = now + meters / self.cfg.speed_mps
            if eta <= now + self.cfg.horizon_seconds:
                candidates[u.target].append((1, eta, uid, False))

        out: dict[str, list[dict]] = {sid: [] for sid in self.cfg.stations}
        for sid, arrivals in candidates.items():
            arrivals.sort(key=lambda item: (item[0], item[1], item[2]))
            free_at = float(now)
            for _, eta, uid, occupied in arrivals:
                # If an occupied truck appears after an earlier forecast arrival, keep its
                # known real start and conservatively continue the schedule from its end.
                start = eta if occupied else max(eta, free_at)
                end = start + self.cfg.occupation_seconds
                out[sid].append({"unit_uuid": uid, "eta": None if occupied else iso(eta),
                    "service_start": iso(start), "free_at": iso(end),
                    "wait_seconds": 0 if occupied else int(round(start - eta))})
                free_at = max(free_at, end)
        return out

    def _decide(self, uid: str, unit: Unit) -> dict:
        now, own = self.now or unit.ts, self.cfg.units[uid]
        eta = {sid: now + distance_m(unit.point, p) / self.cfg.speed_mps
               for sid, p in self.cfg.stations.items()}
        waits: dict[str, float] = {}
        for sid, at in eta.items():
            earlier = [row for row in self.queues[sid] if row["unit_uuid"] != uid and
                       (row["eta"] is None or seconds(row["eta"]) <= at)]
            waits[sid] = max(0.0, seconds(earlier[-1]["free_at"]) - at) if earlier else 0.0
        chosen = min(waits, key=lambda sid: (waits[sid], sid != own, eta[sid]))
        gain = waits[own] - waits[chosen]
        base = {"unit_uuid": uid, "at": iso(now)}
        if gain < self.cfg.min_gain_seconds:
            return {**base, "result": "rejected", "reason": "no_gain"}
        return {**base, "result": "recommended", "from_station": own,
                "to_station": chosen, "gain_seconds": int(round(gain))}
