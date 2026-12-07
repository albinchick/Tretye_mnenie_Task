from virtual_queue.config import Point, Settings
from virtual_queue.engine import QueueEngine, distance_m


def cfg():
    return Settings(stations={"A": Point(0, 0), "B": Point(0, .02)},
                    dump=Point(.01, .01), units={"u1": "A", "u2": "A", "u3": "B"})


def event(uid, ts, lat, lon, speed=36):
    return {"unit_uuid": uid, "ts": ts, "lat": lat, "lon": lon, "speed_kmh": speed}


def test_duplicate_and_out_of_order_are_ignored():
    engine = QueueEngine(cfg())
    engine.ingest(event("u1", 100, .001, 0))
    assert engine.ingest(event("u1", 100, .002, 0)) == ([], [])
    assert engine.ingest(event("u1", 99, .002, 0)) == ([], [])
    assert engine.units["u1"].point.lat == .001


def test_queue_forecast_orders_by_eta_and_assigns_service_slots():
    settings = cfg()
    settings = Settings(**{**settings.__dict__, "min_gain_seconds": 10_000})
    engine = QueueEngine(settings)
    engine.ingest(event("u1", 100, .001, 0))
    queues, _ = engine.ingest(event("u2", 100, .002, 0))
    rows = engine.queues["A"]
    assert len(rows) == 2
    assert rows[0]["unit_uuid"] == "u1"
    assert rows[1]["unit_uuid"] == "u2"
    assert rows[0]["free_at"] < rows[1]["free_at"]
    assert queues


def test_stationary_first_message_claims_station_and_occupies_230_seconds():
    engine = QueueEngine(cfg())
    engine.ingest(event("u1", 100, 0, 0, 0))
    row = engine.queues["A"][0]
    assert row["eta"] is None
    assert row["wait_seconds"] == 0
    assert row["free_at"] == "1970-01-01T00:05:30Z"


def test_queue_change_publishes_only_changed_snapshot():
    engine = QueueEngine(cfg())
    first, _ = engine.ingest(event("u1", 100, .001, 0))
    second, _ = engine.ingest(event("u1", 101, .00091, 0))
    assert first
    assert second == []


def test_exiting_station_geofence_releases_occupancy_early():
    engine = QueueEngine(cfg())
    engine.ingest(event("u1", 100, 0, 0, 0))
    engine.ingest(event("u1", 110, .001, 0, 36))
    assert engine.units["u1"].state == "to_dump"


def test_waiter_is_promoted_after_occupied_slot_expires():
    engine = QueueEngine(cfg())
    engine.ingest(event("u1", 100, 0, 0, 0))
    engine.ingest(event("u2", 100, .02, 0, 36))
    engine.ingest(event("u2", 101, 0, 0, 0))
    assert engine.units["u2"].state == "waiting"
    engine.ingest(event("u2", 330, 0, 0, 0))
    assert engine.units["u2"].state == "at_station"


def test_stale_moving_positions_leave_queue_but_occupied_station_remains():
    engine = QueueEngine(cfg())
    engine.ingest(event("u1", 100, 0, 0, 0))
    engine.ingest(event("u2", 131, 0, 0, 36))
    assert engine.queues["A"][0]["unit_uuid"] == "u1"


def test_arrival_beyond_30_minute_horizon_is_not_queued():
    settings = cfg()
    settings = Settings(**{**settings.__dict__, "horizon_seconds": 60})
    engine = QueueEngine(settings)
    engine.ingest(event("u1", 100, .01, 0))
    assert engine.queues["A"] == []


def test_recommendation_selects_free_alternative():
    engine = QueueEngine(cfg())
    engine.ingest(event("u1", 100, 0, 0, 0))
    decisions = engine.ingest(event("u2", 101, 0, .009, 36))[1]
    assert decisions[0]["result"] == "recommended"
    assert decisions[0]["to_station"] == "B"


def test_recommendation_rejects_when_gain_is_below_threshold():
    engine = QueueEngine(cfg())
    decisions = engine.ingest(event("u2", 100, 0, .009, 36))[1]
    assert decisions[0]["result"] == "rejected"
    assert decisions[0]["reason"] == "no_gain"


def test_dump_state_changes_to_station_only_after_leaving_geofence():
    engine = QueueEngine(cfg())
    engine.ingest(event("u1", 100, 0, 0, 0))
    engine.ingest(event("u1", 101, .001, 0, 36))
    engine.ingest(event("u1", 102, .01, .01, 0))
    assert engine.units["u1"].state == "at_dump"
    engine.ingest(event("u1", 103, .011, .01, 36))
    assert engine.units["u1"].state == "to_station"


def test_stale_event_time_decision_has_explicit_reason():
    engine = QueueEngine(cfg())
    engine.ingest(event("u1", 1000, 0, .02, 36))
    decisions = engine.ingest(event("u2", 100, 0, .009, 36))[1]
    assert decisions[0]["reason"] == "stale_telemetry"


def test_distance_and_bad_telemetry_validation():
    assert distance_m(Point(0, 0), Point(.01, 0)) > 1000
    engine = QueueEngine(cfg())
    try:
        engine.ingest(event("u1", 100, 91, 0))
    except ValueError:
        pass
    else:
        raise AssertionError("invalid latitude must be rejected")
