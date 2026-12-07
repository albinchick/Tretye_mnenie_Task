from dataclasses import dataclass


@dataclass(frozen=True)
class Point:
    lat: float
    lon: float


@dataclass(frozen=True)
class Settings:
    stations: dict[str, Point]
    dump: Point
    units: dict[str, str]
    service_seconds: int = 200
    maneuver_seconds: int = 30
    speed_mps: float = 10.0
    radius_m: float = 50.0
    stopped_kmh: float = 1.0
    decision_radius_m: float = 1500.0
    horizon_seconds: int = 1800
    freshness_seconds: int = 30
    min_gain_seconds: int = 60

    @property
    def occupation_seconds(self) -> int:
        return self.service_seconds + self.maneuver_seconds


SETTINGS = Settings(
    stations={"S1": Point(49.1288, 142.6601), "S2": Point(49.1500, 142.6601),
              "S3": Point(49.1288, 142.6900), "S4": Point(49.1500, 142.6900)},
    dump=Point(49.1394, 142.6750),
    units={f"T-{i:02d}": f"S{(i - 1) % 4 + 1}" for i in range(1, 41)},
)
