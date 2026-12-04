import json
import hashlib
import math
import os
import re
import tempfile
import uuid
import threading
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import altair as alt
import pandas as pd
import requests
import streamlit as st
from sseclient import SSEClient

BASE = "https://diabetes-app-lab-terveyssovellusten-ohjelmistotuotanto.2.rahtiapp.fi"
TEAM_KEY = ""

TEAM_CONFIG = {
    "team_name": "API Simulation Explorer",
    "team_code": "api-simulation-explorer-2026",
    "scenario_ids": [],
    "domains": [],
    "event_types": [],
    "cohort_size": 20,
    "speed": 3600,
    "start_day": 1,
    "loop": True,
    "view": "full",
}

BACKFILL_HOURS = 6
MAX_EVENTS_PER_TYPE = 500
MAX_LOG_EVENTS = 5000

EVENT_DEFS = {
    "observation.glucose_cgm": {
        "title": "CGM glucose",
        "domain": "glucose",
        "fields": [("value", "Glucose", "mg/dL")],
    },
    "observation.glucose_capillary": {
        "title": "Fingerstick glucose",
        "domain": "glucose",
        "fields": [("value", "Glucose", "mg/dL")],
    },
    "insulin.basal_delivery": {
        "title": "Pump basal delivery",
        "domain": "insulin",
        "fields": [
            ("rate_units_per_hour", "Basal rate", "U/hour"),
            ("delivered_units", "Delivered", "U"),
        ],
    },
    "insulin.bolus_delivery": {
        "title": "Pump bolus delivery",
        "domain": "insulin",
        "fields": [("delivered_units", "Delivered", "U")],
    },
    "insulin.reservoir": {
        "title": "Pump reservoir",
        "domain": "insulin / device",
        "fields": [("remaining_units", "Remaining", "U")],
    },
    "insulin.reservoir_change": {
        "title": "Reservoir change",
        "domain": "insulin / device",
        "fields": [("new_reservoir_units", "New reservoir", "U")],
    },
    "insulin.pump_alert": {
        "title": "Pump alert",
        "domain": "insulin / device",
        "fields": [],
    },
    "insulin.pump_status": {
        "title": "Pump status",
        "domain": "insulin / device",
        "fields": [],
    },
    "medication.administration": {
        "title": "Medication / insulin log",
        "domain": "medication / insulin",
        "fields": [("dose", "Dose", None)],
    },
    "patient.meal": {
        "title": "Meal",
        "domain": "nutrition",
        "fields": [("carbohydrate_g", "Carbohydrates", "g")],
    },
    "patient.activity": {
        "title": "Activity",
        "domain": "activity",
        "fields": [("duration_minutes", "Duration", "minutes")],
    },
    "patient.sleep": {
        "title": "Sleep",
        "domain": "activity",
        "fields": [("hours", "Sleep", "hours")],
    },
    "patient.symptom": {
        "title": "Symptom",
        "domain": "patient_reported",
        "fields": [],
    },
    "encounter.start": {
        "title": "Visit / admission start",
        "domain": "encounters",
        "fields": [],
    },
    "encounter.end": {
        "title": "Visit / discharge",
        "domain": "encounters",
        "fields": [],
    },
    "observation.hba1c": {
        "title": "HbA1c",
        "domain": "laboratory",
        "fields": [("value", "HbA1c", "%")],
    },
    "observation.creatinine": {
        "title": "Creatinine",
        "domain": "laboratory",
        "fields": [("value", "Creatinine", "mg/dL")],
    },
    "observation.blood_pressure": {
        "title": "Blood pressure",
        "domain": "vitals",
        "fields": [
            ("systolic", "Systolic", "mmHg"),
            ("diastolic", "Diastolic", "mmHg"),
        ],
    },
    "observation.heart_rate": {
        "title": "Heart rate",
        "domain": "vitals",
        "fields": [("value", "Heart rate", "beats/min")],
    },
    "device.status": {
        "title": "CGM connection status",
        "domain": "device",
        "fields": [],
    },
}

# A browser session subscribes to a shared connection for at most five minutes.
STREAM_SECONDS = 300
REFRESH_SECONDS = 5
VIEWER_TIMEOUT = 30
MAX_CONSECUTIVE_FAILURES = 3
CONNECT_TIMEOUT = 5
READ_TIMEOUT = 10
SAVE_INTERVAL = 30
MAX_DEDUP_KEYS = 15000

# Both SSE and REST require an API-issued key (START_HERE.md, Part 2).
REST_LIMIT_PER_TYPE = 50
REST_FETCH_SECONDS = 45
REST_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
REPLAY_SECONDS = 90
SOURCE_SSE = "Live SSE from Rahti"
SOURCE_REST = "Historical REST records from Rahti (replay)"
SOURCE_LEGACY = "Retained history (original delivery method not recorded)"
MODE_LABELS = {
    "auto": "Automatic: live SSE, then REST replay",
    "rest": "Historical REST replay (uses team key)",
    "sse": "Live SSE only",
}

APP_DIR = Path(__file__).resolve().parent
HISTORY_PATH = Path(os.environ.get(
    "DIABETES_HISTORY_PATH", str(APP_DIR / ".stream_history.json")
))
SEED_PATH = APP_DIR / "sample_data.json"
# Private best-effort local cache. Never commit it or include it in exports.
KEY_CACHE_PATH = Path(os.environ.get("DIABETES_KEY_CACHE_PATH", str(APP_DIR / ".dashboard_team_private.json")))


def load_private_team():
    try:
        data = json.loads(KEY_CACHE_PATH.read_text(encoding="utf-8"))
        if data.get("base") == BASE and data.get("config") == TEAM_CONFIG:
            code, key = data.get("code"), data.get("key")
            if isinstance(code, str) and len(code) >= 4:
                return code, key if isinstance(key, str) and key else None
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    return uuid.uuid4().hex, None


def save_private_team(code, key):
    temp = None
    try:
        KEY_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=KEY_CACHE_PATH.parent,
                                         prefix=".dashboard-key-", delete=False) as out:
            temp = out.name
            json.dump({"base": BASE, "config": TEAM_CONFIG, "code": code, "key": key}, out)
        os.chmod(temp, 0o600)
        os.replace(temp, KEY_CACHE_PATH)
    except OSError:
        pass
    finally:
        if temp and os.path.exists(temp):
            try:
                os.unlink(temp)
            except OSError:
                pass


def cohort_patient_ids(data):
    result = []
    def walk(value):
        if isinstance(value, dict):
            patient_id = value.get("patient_id")
            if isinstance(patient_id, str) and patient_id and patient_id not in result:
                result.append(patient_id)
            for k, item in value.items():
                if k in {"patient_ids", "patients", "items", "members", "cohort"}:
                    walk(item)
        elif isinstance(value, list):
            for item in value:
                if isinstance(item, str) and item.startswith("synthetic-diabetes-v1:"):
                    if item not in result:
                        result.append(item)
                else:
                    walk(item)
    if isinstance(data, dict):
        walk(data.get("cohort", {}))
    return result



def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def event_key(event):
    """Suppress identical replayed/backfilled events within a simulation cycle."""
    raw = json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.blake2b(raw.encode("utf-8"), digest_size=16).digest()


class RollingHistory:
    """Bounded buffers for a single simulation cycle. Caller holds manager.lock."""

    def __init__(self, cycle=1, origin=SOURCE_LEGACY):
        self.cycle = cycle
        self.origin = origin
        self.by_type = {}
        self.log = deque(maxlen=MAX_LOG_EVENTS)
        self.seen = set()
        self.seen_order = deque()

    def remember(self, key):
        if key in self.seen:
            return False
        if len(self.seen_order) >= MAX_DEDUP_KEYS:
            self.seen.remove(self.seen_order.popleft())
        self.seen.add(key)
        self.seen_order.append(key)
        return True

    def append(self, event):
        if not self.remember(event_key(event)):
            return False
        self.log.append(event)
        event_type = event.get("event_type")
        # Unknown types remain visible in the raw inspector, but cannot
        # create an unlimited number of per-type buffers.
        if isinstance(event_type, str) and event_type in EVENT_DEFS:
            self.by_type.setdefault(event_type, deque(maxlen=MAX_EVENTS_PER_TYPE)).append(event)
        return True

    def snapshot(self):
        return {
            "cycle": self.cycle,
            "origin": self.origin,
            "by_type": {kind: list(events) for kind, events in self.by_type.items()},
            "log": list(self.log),
        }

    @classmethod
    def restore(cls, data):
        history = cls(max(1, int(data.get("cycle", 1))), data.get("origin") or SOURCE_LEGACY)
        for kind, events in data.get("by_type", {}).items():
            if kind in EVENT_DEFS and isinstance(events, list):
                recent = [e for e in events[-MAX_EVENTS_PER_TYPE:] if isinstance(e, dict) and not e.get("demo_generated")]
                history.by_type[kind] = deque(recent, maxlen=MAX_EVENTS_PER_TYPE)
                for event in recent:
                    history.remember(event_key(event))
        for event in data.get("log", [])[-MAX_LOG_EVENTS:]:
            if isinstance(event, dict) and not event.get("demo_generated"):
                history.log.append(event)
                history.remember(event_key(event))
        return history


class SnapshotStore:
    """Best-effort local snapshots, plus an optional durable PostgreSQL copy."""

    def __init__(self, database_url=""):
        self.database_url = database_url

    @staticmethod
    def valid(data):
        return (isinstance(data, dict) and data.get("schema_version") == 1
                and isinstance(data.get("current"), dict))

    def connect(self):
        # Optional dependency. No database is needed for normal operation.
        import psycopg
        return psycopg.connect(
            self.database_url, connect_timeout=5,
            options="-c statement_timeout=5000",
        )

    @staticmethod
    def ensure_table(conn):
        conn.execute("""
            CREATE TABLE IF NOT EXISTS diabetes_explorer_history (
                id TEXT PRIMARY KEY,
                snapshot JSONB NOT NULL,
                saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)

    def load(self):
        candidates = []
        errors = []
        try:
            if HISTORY_PATH.is_file():
                data = json.loads(HISTORY_PATH.read_text(encoding="utf-8"))
                if self.valid(data):
                    candidates.append((data, "Local saved history"))
                else:
                    errors.append("Local snapshot has an unsupported format.")
        except Exception:
            errors.append("Local snapshot could not be read.")
        if self.database_url:
            try:
                with self.connect() as conn:
                    self.ensure_table(conn)
                    row = conn.execute(
                        "SELECT snapshot FROM diabetes_explorer_history WHERE id = %s",
                        (TEAM_CONFIG["team_code"],),
                    ).fetchone()
                    if row and self.valid(row[0]):
                        candidates.append((row[0], "Database saved history"))
            except Exception:
                errors.append("Database snapshot unavailable; using local history if possible.")
        if candidates:
            data, source = max(candidates, key=lambda item: item[0].get("saved_at") or "")
            return data, source, "; ".join(errors)
        try:
            if SEED_PATH.is_file():
                data = json.loads(SEED_PATH.read_text(encoding="utf-8"))
                if self.valid(data):
                    return data, "Bundled historical snapshot (sample_data.json)", "; ".join(errors)
                errors.append("sample_data.json has an unsupported format.")
        except Exception:
            errors.append("Bundled history could not be read.")
        return None, "No retained data yet", "; ".join(errors)

    def save(self, snapshot):
        errors = []
        # Atomic replace: a crash during the write does not corrupt the old file.
        temp_name = None
        try:
            HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=HISTORY_PATH.parent,
                prefix=".diabetes-history-", suffix=".tmp", delete=False,
            ) as out:
                temp_name = out.name
                json.dump(snapshot, out, ensure_ascii=False, separators=(",", ":"))
            os.replace(temp_name, HISTORY_PATH)
        except Exception:
            errors.append("Local snapshot could not be saved.")
        finally:
            if temp_name and os.path.exists(temp_name):
                try:
                    os.unlink(temp_name)
                except OSError:
                    pass
        if self.database_url:
            try:
                from psycopg.types.json import Jsonb
                with self.connect() as conn:
                    self.ensure_table(conn)
                    conn.execute("""
                        INSERT INTO diabetes_explorer_history (id, snapshot, saved_at)
                        VALUES (%s, %s, NOW())
                        ON CONFLICT (id) DO UPDATE SET
                            snapshot = EXCLUDED.snapshot, saved_at = EXCLUDED.saved_at
                    """, (TEAM_CONFIG["team_code"], Jsonb(snapshot)))
            except Exception:
                errors.append("Database snapshot could not be saved.")
        return "; ".join(errors)


def historical_items(data):
    """Handle the API's items envelope, or an equivalent list of event objects."""
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for name in ("items", "events", "results", "records", "data"):
            value = data.get(name)
            if isinstance(value, list):
                return value
            if isinstance(value, dict):
                try:
                    return historical_items(value)
                except ValueError:
                    pass
    raise ValueError("Unrecognized historical response format")


def event_time_sort(event):
    """Sort replay by availability time without changing any API records."""
    try:
        value = datetime.fromisoformat(str(event.get("available_at", event.get("event_time", ""))).replace("Z", "+00:00"))
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.timestamp()
    except (ValueError, TypeError, OverflowError, OSError):
        return float("inf")


class StreamManager:
    """One thread-safe manager shared by all browser sessions in this process."""

    def __init__(self, database_url="", configured_team_key=""):
        self.lock = threading.RLock()
        self.store = SnapshotStore(database_url)
        self.current = RollingHistory()
        self.previous = None
        self.requested_mode = "auto"
        self.mode = "idle"
        self.sse_error = ""
        self.rest_error = ""
        self.rest_types_loaded = 0
        self.replay_total = 0
        self.replay_processed = 0
        self.pending_cycle = False
        self.clock = {"sim_time": None, "speed_label": None, "loop": None, "lagging": False}
        self.last_event_at = None
        self.saved_at = None
        self.dirty = False
        self.last_save_attempt = time.monotonic()
        self.thread = None
        self.stop_event = threading.Event()
        self.viewers = {}  # viewer_id -> most recent monotonic heartbeat
        self.run_id = None
        self.deadline = 0.0
        self.configured_team_key = configured_team_key.strip()
        self.private_team_code, cached_key = load_private_team() if not self.configured_team_key else (None, None)
        self.team_key = self.configured_team_key or cached_key
        self.cohort_ids = []
        self.connection_stage = "Not started"
        self.last_http_status = None
        self.connected = False
        self.phase = "paused"
        self.reason = "Click Start live stream when you want to receive new events."
        self.error = ""
        self.failures = 0
        self.total_received = 0
        data, self.source, self.storage_error = self.store.load()
        if data:
            try:
                self.current = RollingHistory.restore(data["current"])
                if isinstance(data.get("previous"), dict):
                    self.previous = RollingHistory.restore(data["previous"])
                self.clock.update(data.get("clock") or {})
                self.last_event_at = data.get("last_event_at")
                self.saved_at = data.get("saved_at")
                # A new server connection may start a different simulation.
                # Keep restored data visible until the first new event arrives.
                self.pending_cycle = bool(self.current.log)
            except Exception:
                self.current = RollingHistory()
                self.previous = None
                self.source = "No retained data yet"
                self.storage_error = "Saved history could not be restored."

    def _request_stop_locked(self, reason):
        if not self.stop_event.is_set():
            self.reason = reason
            self.phase = "stopping"
            self.stop_event.set()

    def _can_continue_locked(self):
        if self.stop_event.is_set():
            return False
        now = time.monotonic()
        if now >= self.deadline:
            self._request_stop_locked("Five-minute live session ended. History retained.")
            return False
        stale = [viewer for viewer, seen in self.viewers.items() if now - seen >= VIEWER_TIMEOUT]
        for viewer in stale:
            del self.viewers[viewer]
        if not self.viewers:
            self._request_stop_locked("No live viewers remain. History retained.")
            return False
        return True

    def can_continue(self):
        with self.lock:
            return self._can_continue_locked()

    def join(self, viewer, mode="auto"):
        """Start a new bounded run, or join the existing shared run."""
        if mode not in MODE_LABELS:
            raise ValueError("Invalid run mode")
        with self.lock:
            if self.thread is not None and self.thread.is_alive():
                if not self._can_continue_locked():
                    return None
                self.viewers[viewer] = time.monotonic()
                return self.run_id
            self.run_id = uuid.uuid4().hex
            self.stop_event = threading.Event()
            self.viewers = {viewer: time.monotonic()}
            self.deadline = time.monotonic() + STREAM_SECONDS
            self.phase = "connecting"
            self.requested_mode = mode
            self.mode = "rest" if mode == "rest" else "sse"
            self.sse_error = ""
            self.rest_error = ""
            self.rest_types_loaded = 0
            self.replay_total = 0
            self.replay_processed = 0
            self.connection_stage = "Preparing connection"
            self.last_http_status = None
            self.reason = "Connecting to the simulation API..."
            self.connected = False
            self.error = ""
            self.failures = 0
            self.thread = threading.Thread(target=self._worker, name="diabetes-data-worker", daemon=True)
            try:
                self.thread.start()
            except RuntimeError:
                self.thread = None
                self.viewers.clear()
                self.phase = "paused"
                self.error = "Could not start the background worker."
                self.reason = "Please try Start live stream again."
                return None
            return self.run_id

    def heartbeat(self, viewer, run_id):
        with self.lock:
            if run_id != self.run_id or self.phase in {"paused", "stopping"}:
                return False
            if not self._can_continue_locked() or viewer not in self.viewers:
                return False
            self.viewers[viewer] = time.monotonic()
            return True

    def leave(self, viewer, run_id):
        with self.lock:
            if run_id == self.run_id:
                self.viewers.pop(viewer, None)
                if not self.viewers and self.phase not in {"paused", "stopping"}:
                    self._request_stop_locked("Live stream stopped. History retained.")

    def _new_team_key(self):
        # The API requires a fresh single-use ticket, with a minimum 2-second wait.
        if self.team_key:
            return self.team_key
        with self.lock:
            self.connection_stage = "Requesting hold ticket (POST /api/v1/team-streams/hold)"
            self.reason = "Requesting the required API registration ticket."
        with requests.Session() as session:
            with session.post(f"{BASE}/api/v1/team-streams/hold", timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as response:
                response.raise_for_status()
                ticket_data = response.json()
            ticket = ticket_data.get("hold_ticket")
            seconds = float(ticket_data.get("hold_seconds", 2))
            if not isinstance(ticket, str) or not ticket or not math.isfinite(seconds) or not 0 <= seconds < 115:
                raise ValueError("Invalid hold ticket response")
            with self.lock:
                self.connection_stage = "Waiting for hold ticket"
                self.reason = "Waiting for the required API hold duration."
            if self.stop_event.wait(max(2, seconds) + 0.5) or not self.can_continue():
                return None
            with self.lock:
                self.connection_stage = "Team registration (POST /api/v1/team-streams)"
                self.reason = "Registering the dashboard using its hold ticket."
            config = dict(TEAM_CONFIG, team_code=self.private_team_code, hold_ticket=ticket)
            with session.post(f"{BASE}/api/v1/team-streams", json=config, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as response:
                response.raise_for_status()
                registered = response.json()
            key = registered.get("team_key")
            if not isinstance(key, str) or not key.strip():
                raise ValueError("Missing team key")
        with self.lock:
            self.team_key = key
            self.cohort_ids = cohort_patient_ids(registered)
            if self.current.log:
                self.pending_cycle = True
        save_private_team(self.private_team_code, key)
        return key

    def _invalidate_auto_key(self):
        if not self.configured_team_key:
            with self.lock:
                self.team_key = None
                self.cohort_ids = []
            save_private_team(self.private_team_code, None)

    def _chunks(self, response):
        # Check the stop condition on network chunks, not only clinical events.
        # A blocked socket is additionally bounded by the requests read timeout.
        for chunk in response.iter_content(chunk_size=128):
            if not self.can_continue():
                return
            if chunk:
                yield chunk

    def _accept_event(self, kind, data, origin=SOURCE_SSE):
        with self.lock:
            if not self._can_continue_locked():
                return False
            if kind == "clinical_event" and isinstance(data, dict):
                if self.pending_cycle or (self.current.log and self.current.origin != origin):
                    if self.current.log:
                        self.previous = self.current
                        self.current = RollingHistory(self.current.cycle + 1, origin)
                    self.pending_cycle = False
                self.current.origin = origin
                if self.current.append(data):
                    self.total_received += 1
                    self.last_event_at = utc_now()
                    self.source = origin
                    self.dirty = True
            elif kind == "clock" and isinstance(data, dict):
                # Only keep the expected clock fields.
                for key in self.clock:
                    if key in data:
                        self.clock[key] = data[key]
                if self.current.log:
                    self.dirty = True
            elif kind == "loop_restart":
                # Do not clear the dashboard. Keep the previous cycle visible
                # until a new clinical event arrives, then archive that cycle.
                self.pending_cycle = True
            return True

    def _snapshot_locked(self):
        return {
            "schema_version": 1,
            "saved_at": utc_now(),
            "last_event_at": self.last_event_at,
            "clock": dict(self.clock),
            "current": self.current.snapshot(),
            "previous": self.previous.snapshot() if self.previous else None,
        }

    def _save_if_needed(self, force=False):
        # Only the worker writes snapshots; never hold the manager lock during I/O.
        with self.lock:
            now = time.monotonic()
            if not self.dirty or (not force and now - self.last_save_attempt < SAVE_INTERVAL):
                return
            self.last_save_attempt = now
            snapshot = self._snapshot_locked()
        error = self.store.save(snapshot)
        with self.lock:
            self.storage_error = error
            # If any configured copy failed, leave dirty so the next run can retry.
            self.dirty = bool(error)
            if not error:
                self.saved_at = snapshot["saved_at"]

    def _run_sse(self):
        """Return False on failure, True on a normal stop. Auto may try REST."""
        failures = 0
        with self.lock:
            self.mode = "sse"
        while self.can_continue():
            try:
                key = self._new_team_key()
                if not key or not self.can_continue():
                    return True
                with self.lock:
                    self.connection_stage = "SSE connection (GET /api/v1/team-streams/{key}/stream)"
                url = f"{BASE}/api/v1/team-streams/{quote(key, safe='')}/stream"
                with requests.get(url, params={"backfill_hours": BACKFILL_HOURS}, stream=True,
                                  timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
                                  headers={"Accept": "text/event-stream"}) as response:
                    response.raise_for_status()
                    if not self.can_continue():
                        return True
                    with self.lock:
                        self.connected = True
                        self.connection_stage = "Receiving SSE events"
                        self.last_http_status = None
                        self.phase = "live"
                        self.reason = "Receiving live SSE events from Rahti."
                        self.error = ""
                    client = SSEClient(self._chunks(response))
                    for message in client.events():
                        if not self.can_continue():
                            return True
                        if message.event == "stream_complete":
                            with self.lock:
                                self._request_stop_locked("Simulation completed. History retained.")
                            return True
                        if message.event in {"clinical_event", "clock"}:
                            try:
                                data = json.loads(message.data)
                            except (ValueError, TypeError):
                                continue
                            if not isinstance(data, dict):
                                continue
                        elif message.event == "loop_restart":
                            data = {}
                        else:
                            continue
                        if not self._accept_event(message.event, data, SOURCE_SSE):
                            return True
                        if message.event in {"clinical_event", "clock"}:
                            failures = 0
                            with self.lock:
                                self.failures = 0
                        self._save_if_needed()
                if not self.can_continue():
                    return True
                raise ConnectionError("Stream closed by API")
            except Exception as exc:
                if not self.can_continue():
                    return True
                failures += 1
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if status in {401, 404} and self.connection_stage.startswith("SSE connection"):
                    self._invalidate_auto_key()
                with self.lock:
                    self.connected = False
                    self.failures = failures
                    self.last_http_status = status
                    failure = f"HTTP {status}" if status is not None else type(exc).__name__
                    self.sse_error = f"{self.connection_stage}: {failure}"
                    self.error = self.sse_error
                    if status in {400, 401, 403, 404, 405, 409, 422} or failures >= MAX_CONSECUTIVE_FAILURES:
                        return False
                    self.phase = "connecting"
                    self.reason = f"Live connection interrupted. Retrying ({failures}/{MAX_CONSECUTIVE_FAILURES})..."
                self._save_if_needed()
                self.stop_event.wait(min(2 ** failures, 8))
        return True

    def _fetch_rest(self):
        """Read a bounded sample using the existing patient history endpoint."""
        records = []
        seen = set()
        with self.lock:
            self.mode = "rest"
            self.phase = "connecting"
            self.connected = False
            self.connection_stage = "Fetching historical REST data (GET patient events)"
            self.reason = "Obtaining the team key for authenticated REST history."
            self.error = ""
            self.last_http_status = None
            self.failures = 0
        try:
            team_key = self._new_team_key()
            if not team_key or not self.can_continue():
                return records
            if not self.cohort_ids:
                with self.lock:
                    self.connection_stage = "Reading team cohort (GET /api/v1/team-streams/{key})"
                with requests.get(f"{BASE}/api/v1/team-streams/{quote(team_key, safe='')}", timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as response:
                    response.raise_for_status()
                    self.cohort_ids = cohort_patient_ids(response.json())
            if not self.cohort_ids:
                with self.lock:
                    self.connection_stage = "Reading public patient list"
                with requests.get(f"{BASE}/api/v1/patients", params={"limit": 1}, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as response:
                    response.raise_for_status()
                    items = historical_items(response.json())
                self.cohort_ids = [item["patient_id"] for item in items if isinstance(item, dict) and isinstance(item.get("patient_id"), str) and item["patient_id"]]
            if not self.cohort_ids:
                raise ValueError("No patient identifiers returned by API")
        except Exception as exc:
            if not self.can_continue():
                return records
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status in {401, 404} and self.connection_stage.startswith("Reading team cohort"):
                self._invalidate_auto_key()
            with self.lock:
                self.last_http_status = status
                self.rest_error = f"{self.connection_stage}: " + (f"HTTP {status}" if status is not None else type(exc).__name__)
            return records
        fetch_deadline = min(self.deadline, time.monotonic() + REST_FETCH_SECONDS)
        patient_id = self.cohort_ids[0]
        url = f"{BASE}/api/v1/patients/{quote(patient_id, safe='')}/events"
        with self.lock:
            self.connection_stage = "Fetching authenticated historical REST data (GET patient events)"
        for index, kind in enumerate(EVENT_DEFS, 1):
            if not self.can_continue() or time.monotonic() >= fetch_deadline:
                break
            with self.lock:
                self.reason = f"Loading historical API data ({index}/{len(EVENT_DEFS)} event types)."
            try:
                with requests.get(url, params={"key": team_key, "event_types": kind, "limit": REST_LIMIT_PER_TYPE, "view": "full"},
                                  timeout=(CONNECT_TIMEOUT, READ_TIMEOUT), stream=True,
                                  headers={"Accept": "application/json"}) as response:
                    response.raise_for_status()
                    raw = bytearray()
                    for chunk in response.iter_content(chunk_size=16384):
                        if not self.can_continue() or time.monotonic() >= fetch_deadline:
                            return records
                        if len(raw) + len(chunk) > REST_MAX_RESPONSE_BYTES:
                            raise ValueError("Historical response exceeded size limit")
                        raw.extend(chunk)
                    items = historical_items(json.loads(raw))
                for event in items[:REST_LIMIT_PER_TYPE]:
                    if (not isinstance(event, dict) or event.get("event_type") != kind
                            or event.get("patient_id") != patient_id
                            or not isinstance(event.get("payload"), dict)
                            or not event.get("event_time") or not event.get("available_at")):
                        continue
                    key = event_key(event)
                    if key not in seen:
                        seen.add(key)
                        records.append(event)
                with self.lock:
                    self.rest_types_loaded += 1
            except Exception as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if status in {401, 404}:
                    self._invalidate_auto_key()
                with self.lock:
                    self.last_http_status = status
                    failure = f"HTTP {status}" if status is not None else type(exc).__name__
                    self.rest_error = f"Historical REST request: {failure}"
                # Avoid hammering an unavailable/protected endpoint. Existing
                # successful records can still be replayed as a partial sample.
                if status in {401, 403, 404, 405, 429} or status is None or status >= 500:
                    break
        records.sort(key=event_time_sort)
        return records

    def _run_replay(self, records):
        if not records or not self.can_continue():
            return
        with self.lock:
            self.phase = "live"
            self.connected = False
            self.mode = "rest"
            self.connection_stage = "Replaying fetched historical REST records"
            self.error = ""
            self.replay_total = len(records)
            self.replay_processed = 0
            self.pending_cycle = bool(self.current.log)
            self.clock = {"sim_time": None, "speed_label": "Historical replay", "loop": False, "lagging": False}
            self.reason = "Replaying historical records fetched from Rahti, not live SSE."
        batch_size = max(1, math.ceil(len(records) / REPLAY_SECONDS))
        for offset in range(0, len(records), batch_size):
            if not self.can_continue():
                return
            for event in records[offset:offset + batch_size]:
                if not self._accept_event("clinical_event", event, SOURCE_REST):
                    return
                with self.lock:
                    self.clock["sim_time"] = event.get("available_at")
                    self.replay_processed += 1
            self._save_if_needed()
            if self.replay_processed < len(records):
                self.stop_event.wait(1)
        with self.lock:
            self._request_stop_locked("Historical REST replay completed. API records retained.")

    def _worker(self):
        """One shared, bounded worker for SSE or replay; no Streamlit calls."""
        try:
            if self.requested_mode in {"auto", "sse"}:
                normal_stop = self._run_sse()
                if normal_stop or not self.can_continue():
                    return
                if self.requested_mode == "sse" or not self.team_key:
                    with self.lock:
                        self._request_stop_locked("Live SSE unavailable. Both SSE and REST require a valid key. Check diagnostics or configure a valid key from the Rahti website.")
                    return
            if self.can_continue():
                records = self._fetch_rest()
                if not self.can_continue():
                    return
                if records:
                    records.sort(key=event_time_sort)
                    self._run_replay(records)
                else:
                    with self.lock:
                        self.error = self.rest_error or "No usable historical REST records returned."
                        self._request_stop_locked("No API records available. Retained history is unchanged. Check diagnostics or create a valid key on the Rahti website.")
        except Exception as exc:
            with self.lock:
                self.error = f"Data worker: {type(exc).__name__}"
                self._request_stop_locked("Data worker stopped. Retained history is unchanged where available.")
        finally:
            with self.lock:
                self.connected = False
                if not self.stop_event.is_set():
                    self._request_stop_locked("Session ended. History retained.")
            try:
                self._save_if_needed(force=True)
            finally:
                with self.lock:
                    self.viewers.clear()
                    self.phase = "paused"

    def view(self, use_previous=False):
        """A consistent snapshot for rendering, not references to mutable deques."""
        with self.lock:
            history = self.previous if use_previous and self.previous else self.current
            return {
                "history": history.snapshot(),
                "has_previous": self.previous is not None,
                "mode": self.mode,
                "requested_mode": self.requested_mode,
                "sse_error": self.sse_error,
                "rest_error": self.rest_error,
                "rest_types_loaded": self.rest_types_loaded,
                "replay_total": self.replay_total,
                "replay_processed": self.replay_processed,
                "clock": dict(self.clock),
                "phase": self.phase,
                "connected": self.connected,
                "reason": self.reason,
                "error": self.error,
                "failures": self.failures,
                "remaining": max(0, math.ceil(self.deadline - time.monotonic())) if self.phase in {"connecting", "live"} else 0,
                "viewers": len(self.viewers),
                "thread_alive": bool(self.thread and self.thread.is_alive()),
                "team_created": bool(self.team_key),
                "key_source": "Configured existing key" if self.configured_team_key else "Automatic registration / private cache",
                "connection_stage": self.connection_stage,
                "last_http_status": self.last_http_status,
                "source": history.origin if history.log else "No retained API data yet",
                "storage_error": self.storage_error,
                "saved_at": self.saved_at,
                "last_event_at": self.last_event_at,
                "total_received": self.total_received,
                "pending_cycle": self.pending_cycle,
                "database_configured": bool(self.store.database_url),
            }

    def export(self):
        with self.lock:
            data = self._snapshot_locked()
        return json.dumps(data, ensure_ascii=False, indent=2)


def history_database_url():
    # Optional: configure in Streamlit Secrets, never commit database passwords.
    url = os.environ.get("HISTORY_DATABASE_URL", "")
    if not url:
        try:
            url = st.secrets.get("HISTORY_DATABASE_URL", "")
        except Exception:
            pass  # App also works with no secrets file.
    return str(url or "").strip()


def configured_dashboard_key():
    # Optional: put a valid API-issued key in Streamlit Secrets, not GitHub.
    key = os.environ.get("DIABETES_DASHBOARD_TEAM_KEY", "")
    if not key:
        try:
            key = st.secrets.get("DIABETES_DASHBOARD_TEAM_KEY", "")
        except Exception:
            pass
    return str(key or TEAM_KEY or "").strip()


@st.cache_resource
def get_manager(database_url, configured_team_key):
    return StreamManager(database_url, configured_team_key)


def valid_student_team_code(code):
    """Client-side validation for a student-chosen identifier, not an API key."""
    return isinstance(code, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{3,31}", code) is not None


def student_python_setup(team_code="your-team-code"):
    if not valid_student_team_code(team_code):
        raise ValueError("Invalid student team code")
    return f'''import json
import re
import os
import time
import hashlib
from pathlib import Path
from urllib.parse import quote

import requests

BASE = "{BASE}"
TEAM_CODE = {json.dumps(team_code)}  # Choose your own letters/numbers, - or _.
TEAM_NAME = "Student Team"  # Choose your team name.
EXISTING_TEAM_KEY = os.getenv("DIABETES_TEAM_KEY", "")  # Optional existing key.

# Register automatically on first use; remember the real API key locally.
# TEAM_CODE is your chosen identifier, not the server-issued TEAM_KEY.
if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{{3,31}}", TEAM_CODE):
    raise ValueError("Choose a team code of 4-32 letters/numbers, - or _.")

key_dir = Path.home() / ".diabetes-api-explorer"
# Keep the password out of filenames and the project repository.
key_id = hashlib.sha256((BASE + "|" + TEAM_NAME + "|" + TEAM_CODE + "|{TEAM_CONFIG['cohort_size']}|{TEAM_CONFIG['speed']}|full").encode()).hexdigest()
key_file = key_dir / (key_id + ".key")

if EXISTING_TEAM_KEY.strip():
    TEAM_KEY = EXISTING_TEAM_KEY.strip()
else:
    try:
        TEAM_KEY = key_file.read_text(encoding="utf-8").strip()
    except OSError:
        TEAM_KEY = ""

if not TEAM_KEY:
    config = {{
        "team_name": TEAM_NAME,
        "team_code": TEAM_CODE,
        "scenario_ids": [],
        "domains": [],
        "event_types": [],
        "cohort_size": {TEAM_CONFIG["cohort_size"]},
        "speed": {TEAM_CONFIG["speed"]},
        "start_day": 1,
        "loop": True,
        "view": "full",
    }}
    # Request a fresh single-use ticket, wait, then register.
    with requests.Session() as session:
        ticket_response = session.post(f"{{BASE}}/api/v1/team-streams/hold", timeout=30)
        ticket_response.raise_for_status()
        ticket = ticket_response.json()
        time.sleep(max(2, float(ticket["hold_seconds"])) + 0.5)
        config["hold_ticket"] = ticket["hold_ticket"]
        registration = session.post(f"{{BASE}}/api/v1/team-streams", json=config, timeout=30)
        registration.raise_for_status()
        TEAM_KEY = registration.json()["team_key"]
    if not isinstance(TEAM_KEY, str) or not TEAM_KEY:
        raise ValueError("API did not return a usable team key")
    # Cache outside the project repository; a read-only filesystem
    # should not prevent the student from connecting.
    try:
        key_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        key_file.touch(mode=0o600, exist_ok=True)
        key_file.write_text(TEAM_KEY, encoding="utf-8")
    except OSError:
        print("Team registered, but the key could not be cached locally.")

# Keep the actual key private. If it stops working, obtain a new one
# on the Rahti website and set DIABETES_TEAM_KEY or remove the old local cache.
'''


def python_sse_example(event_type, team_code="your-team-code"):
    return student_python_setup(team_code) + f'''
from sseclient import SSEClient

# Stream using the API-issued key, not the arbitrary team code.
url = (
    f"{{BASE}}/api/v1/team-streams/"
    f"{{quote(TEAM_KEY, safe='')}}/stream?backfill_hours={BACKFILL_HOURS}"
)
with requests.get(
    url, stream=True, timeout=(10, 30),
    headers={{"Accept": "text/event-stream"}},
) as response:
    response.raise_for_status()
    for message in SSEClient(response).events():
        if message.event == "stream_complete":
            break
        if message.event != "clinical_event":
            continue
        event = json.loads(message.data)
        if event["event_type"] == "{event_type}":
            print(event)
            # Main fields available to your app:
            patient_id = event["patient_id"]
            event_time = event["event_time"]
            available_at = event["available_at"]
            payload = event["payload"]
            quality = event["quality"]
'''


def javascript_sse_example(event_type, team_code="your-team-code"):
    if not valid_student_team_code(team_code):
        raise ValueError("Invalid student team code")
    return f'''const BASE = "{BASE}";
const TEAM_CODE = {json.dumps(team_code)}; // Choose your own letters/numbers, - or _.
const TEAM_NAME = "Student Team"; // Choose your team name.
const EXISTING_TEAM_KEY = ""; // Optional existing key; never commit it.

// Register automatically on first use. Remember the server-issued key
// in this browser session; TEAM_CODE itself is not a valid API key.
async function getTeamKey() {{
  if (!/^[A-Za-z0-9][A-Za-z0-9_-]{{3,31}}$/.test(TEAM_CODE)) {{
    throw new Error("Choose a team code of 4-32 letters/numbers, - or _.");
  }}
  if (EXISTING_TEAM_KEY.trim()) return EXISTING_TEAM_KEY.trim();
  const storageKey = `diabetes-api:${{BASE}}:${{TEAM_NAME}}:${{TEAM_CODE}}:{TEAM_CONFIG["cohort_size"]}:{TEAM_CONFIG["speed"]}:full`;
  try {{
    const saved = sessionStorage.getItem(storageKey);
    if (saved) return saved;
  }} catch (error) {{
    // Browser storage may be unavailable; continue without caching.
  }}

  // Request the required hold ticket before registration.
  const hold = await fetch(`${{BASE}}/api/v1/team-streams/hold`, {{method: "POST"}});
  if (!hold.ok) throw new Error(`Hold ticket request failed: ${{hold.status}}`);
  const {{hold_ticket, hold_seconds}} = await hold.json();
  await new Promise(resolve => setTimeout(resolve, (Math.max(2, hold_seconds) + 0.5) * 1000));
  const response = await fetch(`${{BASE}}/api/v1/team-streams`, {{
    method: "POST",
    headers: {{"Content-Type": "application/json"}},
    body: JSON.stringify({{
      hold_ticket,
      team_name: TEAM_NAME,
      team_code: TEAM_CODE,
      scenario_ids: [],
      domains: [],
      event_types: [],
      cohort_size: {TEAM_CONFIG["cohort_size"]},
      speed: {TEAM_CONFIG["speed"]},
      start_day: 1,
      loop: true,
      view: "full"
    }})
  }});
  if (!response.ok) throw new Error(`Team registration failed: ${{response.status}}`);
  const {{team_key}} = await response.json();
  if (typeof team_key !== "string" || !team_key) {{
    throw new Error("API did not return a usable team key");
  }}
  try {{ sessionStorage.setItem(storageKey, team_key); }} catch (error) {{}}
  return team_key;
}}

let stream;
async function startStream() {{
  const TEAM_KEY = await getTeamKey();
  stream = new EventSource(
    `${{BASE}}/api/v1/team-streams/${{encodeURIComponent(TEAM_KEY)}}/stream?backfill_hours={BACKFILL_HOURS}`
  );
  stream.addEventListener("clinical_event", (message) => {{
    const event = JSON.parse(message.data);
    if (event.event_type === "{event_type}") {{
      console.log(event);
      // Feed the event into your web/mobile state:
      // updateAppState(event);
    }}
  }});
  stream.addEventListener("clock", (message) => {{
    const clock = JSON.parse(message.data);
    console.log("simulated time:", clock.sim_time);
  }});
  stream.addEventListener("loop_restart", () => {{
    console.log("simulation restarted from day 1");
  }});
  stream.addEventListener("stream_complete", () => stream.close());
  stream.onerror = (error) => console.error("stream error", error);
}}

function stopStream() {{
  if (stream) stream.close();
}}

// Call stopStream() when leaving the live view.
startStream().catch(console.error);
'''


def rest_example(event_type, patient_id=None, team_code="your-team-code"):
    return student_python_setup(team_code) + f'''
# Historical records require the API-issued key (?key=TEAM_KEY).
PATIENT_ID = {patient_id!r}
if not PATIENT_ID:
    patients = requests.get(f"{{BASE}}/api/v1/patients", params={{"limit": 1}}, timeout=15)
    patients.raise_for_status()
    PATIENT_ID = patients.json()["items"][0]["patient_id"]

r = requests.get(
    f"{{BASE}}/api/v1/patients/{{quote(PATIENT_ID, safe='')}}/events",
    params={{
        "key": TEAM_KEY,
        "event_types": "{event_type}",
        "limit": 100,
        "view": "full",
    }},
    timeout=15,
)
r.raise_for_status()
for event in r.json()["items"]:
    print(event)
'''


def rows_for_event_type(event_type, patient_filter, events_by_type):
    definition = EVENT_DEFS[event_type]
    rows = []

    for ev in events_by_type.get(event_type, []):
        if patient_filter != "All patients" and ev.get("patient_id") != patient_filter:
            continue

        payload = ev.get("payload") or {}

        for field_name, label, default_unit in definition["fields"]:
            value = payload.get(field_name)

            if value is None or isinstance(value, bool):
                continue

            try:
                value = float(value)
            except (TypeError, ValueError):
                continue

            rows.append({
                "time": ev.get("event_time"),
                "available_at": ev.get("available_at"),
                "patient_id": ev.get("patient_id"),
                "series": label,
                "value": value,
                "unit": payload.get("unit") or default_unit or "",
                "quality": (ev.get("quality") or {}).get("status"),
            })

    return rows


def make_chart(event_type, patient_filter, events_by_type):
    rows = rows_for_event_type(event_type, patient_filter, events_by_type)

    if not rows:
        return None

    df = pd.DataFrame(rows)
    df["time"] = pd.to_datetime(df["time"], utc=True, errors="coerce")
    df = df.dropna(subset=["time"]).sort_values("time")

    if df.empty:
        return None

    if event_type == "observation.glucose_cgm":
        gaps = df.groupby(["patient_id", "series"], dropna=False)["time"].diff().gt(pd.Timedelta(minutes=30))
        df["segment"] = gaps.groupby([df["patient_id"], df["series"]], dropna=False).cumsum().astype(str)
    else:
        df["segment"] = "0"
    return (
        alt.Chart(df)
        .mark_line(point=True)
        .encode(
            x=alt.X("time:T", title="Simulated event time"),
            y=alt.Y("value:Q", title="Value", scale=alt.Scale(zero=False)),
            color=alt.Color("series:N", title="Measurement"),
            detail=[alt.Detail("patient_id:N"), alt.Detail("segment:N")],
            tooltip=[
                alt.Tooltip("time:T", title="Event time"),
                alt.Tooltip("available_at:N", title="Available at"),
                alt.Tooltip("patient_id:N", title="Patient"),
                alt.Tooltip("series:N", title="Measurement"),
                alt.Tooltip("value:Q", title="Value"),
                alt.Tooltip("unit:N", title="Unit"),
                alt.Tooltip("quality:N", title="Quality"),
            ],
        )
        .properties(height=330)
        .interactive()
    )


def latest_for_type(event_type, patient_filter, events_by_type):
    if patient_filter == "All patients":
        events = events_by_type.get(event_type, [])
        return events[-1] if events else None

    for ev in reversed(events_by_type.get(event_type, [])):
        if ev.get("patient_id") == patient_filter:
            return ev

    return None


def status_table(event_type, patient_filter, events_by_type):
    rows = []

    for ev in reversed(events_by_type.get(event_type, [])):
        if patient_filter != "All patients" and ev.get("patient_id") != patient_filter:
            continue

        rows.append({
            "event_time": ev.get("event_time"),
            "patient_id": ev.get("patient_id"),
            "payload": json.dumps(ev.get("payload"), ensure_ascii=False),
        })

        if len(rows) >= 30:
            break

    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Streamlit UI: idle by default; only the live fragment refreshes automatically.
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="Diabetes API Simulation Explorer",
    page_icon="📡",
    layout="wide",
)

manager = get_manager(history_database_url(), configured_dashboard_key())
if "viewer_id" not in st.session_state:
    st.session_state.viewer_id = uuid.uuid4().hex
if "live_run_id" not in st.session_state:
    st.session_state.live_run_id = None

st.title("📡 Diabetes App Lab — API Simulation Explorer")
st.caption("Educational synthetic simulation. Not medical advice or a clinical monitoring device.")
st.info(
    "Explore previously received events, graphs, JSON and integration code without "
    "running a live stream. Start a session for up to five minutes. Automatic mode tries "
    "live SSE first, then authenticated historical REST replay if SSE is unavailable. "
    "Both modes use a valid team key. The dashboard obtains it using the documented hold ticket. "
    "Only actual API records are displayed."
)

# This field only personalizes the examples. It never registers a team
# or starts an additional SSE connection from the shared dashboard.
with st.expander("Getting started: choose your own student team code (SSE and REST)", expanded=False):
    st.markdown(
        "Choose your own **TEAM_CODE** below (for example `team123`, `12345` or "
        "`group-05`). The Python and JavaScript examples automatically use this code. "
        "When you run a copied example privately, it obtains a hold ticket, waits the "
        "required duration and registers the team if needed. The API issues the real `team_key`. "
        "You can also create your key on the Rahti website using Hold to create team key."
    )
    entered_team_code = st.text_input(
        "Your student team code (private)",
        type="password",
        value="",
        placeholder="e.g. group05",
        max_chars=32,
        key="student_team_code",
        help="4-32 letters or numbers, with optional hyphens or underscores after the first character.",
    ).strip()
    if valid_student_team_code(entered_team_code):
        example_team_code = entered_team_code
        st.success("Your integration examples now use your chosen team code. Do not publish it.")
    else:
        example_team_code = "your-team-code"
        if entered_team_code:
            st.warning(
                "Invalid team code. Start with a letter or number; use only letters, "
                "numbers, hyphens and underscores (4 to 32 characters)."
            )
        st.info("Enter your own code here, or replace 'your-team-code' in the copied example.")
    st.caption(
        "The team code is a short password, not the API key. Keep both out of public "
        "repositories and screenshots. Same team name + code + settings recreates the same "
        "key and clock, as documented in START_HERE.md. Python caches the key privately; "
        "JavaScript caches it in the browser session. For an existing team, reuse its real "
        "key. If a key stops working, regenerate it on the Rahti website. Browser registration "
        "requires cross-origin access. REST history also requires key=TEAM_KEY."
    )
    st.markdown(f"[Create or renew a team key on the Rahti website]({BASE}/)")


with st.sidebar:
    st.header("Simulation settings")
    st.write(f"**Simulated cohort:** {TEAM_CONFIG['cohort_size']} patients")
    st.write(f"**Configured speed:** {TEAM_CONFIG['speed']}")
    st.write(f"**Live session:** {STREAM_SECONDS // 60} minutes")
    st.write(f"**Live refresh:** every {REFRESH_SECONDS} seconds")
    st.write(f"**Viewer timeout:** {VIEWER_TIMEOUT} seconds")
    st.caption("No student login is required for the dashboard. Both API modes use the shared dashboard key. REST replay uses one API-returned patient, with up to 50 records per event type.")


def show_event_type(event_type, patient_filter, events_by_type, student_team_code):
    definition = EVENT_DEFS[event_type]
    count = sum(
        1 for ev in events_by_type.get(event_type, [])
        if patient_filter == "All patients" or ev.get("patient_id") == patient_filter
    )
    st.divider()
    st.subheader(f"{definition['title']} · `{event_type}` · {count} recent events")
    st.caption(f"Domain: {definition['domain']}")

    graph_col, json_col = st.columns([1.45, 1], gap="large")
    with graph_col:
        if definition["fields"]:
            chart = make_chart(event_type, patient_filter, events_by_type)
            if chart is not None:
                st.altair_chart(chart, use_container_width=True)
            else:
                st.info("No numeric events retained for this selection yet.")
        else:
            df = status_table(event_type, patient_filter, events_by_type)
            if not df.empty:
                st.dataframe(df, use_container_width=True, hide_index=True, height=330)
            else:
                st.info("No events retained for this selection yet.")
    with json_col:
        st.markdown("#### Latest event JSON")
        latest = latest_for_type(event_type, patient_filter, events_by_type)
        if latest is not None:
            st.code(json.dumps(latest, indent=2, ensure_ascii=False), language="json")
        else:
            st.code(json.dumps({"waiting_for": event_type, "message": "No event received yet."}, indent=2), language="json")

    st.markdown("#### How your application gets this data")
    st.caption(
        "Change your team name and code in the copied examples (or use your existing key). "
        "Both SSE and REST examples obtain a hold ticket and register if needed. "
        "Keep your team code and the issued key private; do not commit them to GitHub."
    )
    rest_tab, py_tab, js_tab = st.tabs(["REST history (authenticated)", "Python SSE", "JavaScript / Web SSE"])
    with py_tab:
        st.code(python_sse_example(event_type, student_team_code), language="python")
    with js_tab:
        st.code(javascript_sse_example(event_type, student_team_code), language="javascript")
    with rest_tab:
        example_patient = patient_filter if patient_filter != "All patients" else None
        st.code(rest_example(event_type, example_patient, student_team_code), language="python")


# A full app rerun after Start/Stop changes the fragment's timer. In historical
# mode run_every=None, so there are no automatic app reruns at all.
@st.fragment(run_every=REFRESH_SECONDS if st.session_state.live_run_id else None)
def dashboard():
    viewer = st.session_state.viewer_id
    subscription = st.session_state.live_run_id
    if subscription and not manager.heartbeat(viewer, subscription):
        st.session_state.live_run_id = None
        st.rerun()  # Turn off the fragment timer, including on auto-expiry.
    watching = bool(st.session_state.live_run_id)
    state = manager.view()

    st.subheader("Streaming and replay controls")
    active = state["phase"] in {"connecting", "live", "stopping"}
    if st.session_state.get("delivery_mode") not in MODE_LABELS:
        st.session_state.delivery_mode = "auto"
    requested_mode = st.selectbox("Data delivery mode", list(MODE_LABELS),
                                  format_func=lambda value: MODE_LABELS[value],
                                  disabled=active, key="delivery_mode")
    if active:
        st.caption(f"Current shared session: {MODE_LABELS[state['requested_mode']]}. Join the running session or wait for it to finish to change modes.")
    else:
        st.caption("Automatic mode tries live SSE then authenticated REST replay. Both modes reuse the same issued team key.")
    start_col, stop_col, refresh_col = st.columns(3)
    start_label = "Join shared session" if active and not watching else "Start session"
    with start_col:
        if st.button(start_label, type="primary", disabled=watching, use_container_width=True, key="start_live"):
            run_id = manager.join(viewer, requested_mode)
            if run_id:
                st.session_state.live_run_id = run_id
                st.session_state.cycle_choice = "Latest available cycle"
                st.rerun()
            else:
                st.warning("The previous connection is closing or could not start. Refresh and try again.")
    with stop_col:
        if st.button("Stop my session", disabled=not watching, use_container_width=True, key="stop_live"):
            manager.leave(viewer, st.session_state.live_run_id)
            st.session_state.live_run_id = None
            st.rerun()
    with refresh_col:
        if st.button("Refresh dashboard", use_container_width=True, key="refresh_history"):
            st.rerun()

    if watching and state["phase"] == "live":
        if state["mode"] == "rest":
            st.info("Historical REST replay - real API records fetched earlier in this session, not a live SSE connection.")
        else:
            st.success("Live SSE connected. Your dashboard updates automatically.")
    elif watching:
        st.info("Preparing your shared session. " + state["reason"])
    elif active:
        st.info("Historical view. A shared session is active; join to receive automatic updates.")
    else:
        st.info("Historical view - streaming/replay paused. Retained records remain available.")

    if state["phase"] in {"connecting", "live"}:
        remaining = state["remaining"]
        st.caption(f"Session auto-stops in at most {remaining // 60:02d}:{remaining % 60:02d} · {state['viewers']} active viewer(s)")
        st.progress(min(1.0, remaining / STREAM_SECONDS))
    if state["replay_total"]:
        st.caption(f"Replay progress: {state['replay_processed']}/{state['replay_total']} records")
    st.caption(state["reason"])
    if state["sse_error"]:
        st.warning("Live SSE unavailable: " + state["sse_error"])
    if state["rest_error"]:
        st.warning("REST fallback: " + state["rest_error"] + ". Any successfully fetched records can still be replayed.")
    if state["error"] and state["error"] not in {state["sse_error"], state["rest_error"]}:
        st.warning(state["error"])
    if state["storage_error"]:
        st.warning(state["storage_error"])

    # A distinct snapshot is kept for the most recent completed simulation cycle.
    cycle_options = ["Latest available cycle", "Latest API history"]
    if state["has_previous"]:
        cycle_options.append("Previous API cycle")
    if st.session_state.get("cycle_choice") not in cycle_options:
        st.session_state.cycle_choice = cycle_options[0]
    cycle_choice = st.selectbox("Simulation history", cycle_options, key="cycle_choice")
    if cycle_choice == "Previous API cycle":
        state = manager.view(use_previous=True)
    elif cycle_choice == "Latest API history":
        state = manager.view()
    history = state["history"]
    event_log = history["log"]
    events_by_type = history["by_type"]
    clock_state = state["clock"]

    st.caption(f"Showing cycle {history['cycle']} · {state['source']}")
    if state["pending_cycle"] and cycle_choice == "Latest available cycle":
        st.caption("A new cycle is starting. The existing history stays visible until the next clinical event arrives.")
    if cycle_choice == "Previous API cycle":
        st.caption("This is the retained previous API cycle. The displayed clock refers to the most recent API session.")
    st.caption(f"Last event received (UTC): {state['last_event_at'] or 'Not yet received'} · Last saved (UTC): {state['saved_at'] or 'Not yet saved'}")
    if not event_log and not events_by_type:
        st.info("No API records in this view yet. Start an API session. If the connection fails, check diagnostics or create a valid key on the Rahti website.")

    # Build the patient list from both rolling buffers (rare event types can
    # remain in the per-type history even after leaving the overall raw log).
    patients = sorted({ev.get("patient_id") for ev in event_log if isinstance(ev.get("patient_id"), str)} |
                      {ev.get("patient_id") for values in events_by_type.values() for ev in values
                       if isinstance(ev.get("patient_id"), str)})
    patient_options = ["All patients"] + patients
    if st.session_state.get("patient_filter") not in patient_options:
        st.session_state.patient_filter = patient_options[0]
    patient_filter = st.selectbox("Patient shown in graphs", patient_options, key="patient_filter")

    metrics = st.columns(4)
    metrics[0].metric("Recent events", len(event_log))
    metrics[1].metric("Active event types", sum(bool(events) for events in events_by_type.values()))
    metrics[2].metric("Patients observed", len(patients))
    metrics[3].metric("Lagging (SSE clock)", ("YES" if clock_state.get("lagging") else "No") if state["mode"] == "sse" else "N/A")
    if clock_state.get("sim_time"):
        st.caption(f"Session event/clock time: {clock_state['sim_time']} · {clock_state.get('speed_label') or TEAM_CONFIG['speed']}")
    if clock_state.get("lagging"):
        st.warning("The API reports lagging. Consider lowering the simulation speed or cohort size if this persists.")

    # Only one event type is rendered during live streaming. All 20 event
    # types and their original code examples remain accessible from the menu.
    show_only_active = st.checkbox("Only show event types already received", value=False, key="only_active")
    available_types = [kind for kind in EVENT_DEFS if not show_only_active or events_by_type.get(kind)]
    show_all = False
    if not watching:
        show_all = st.checkbox("Show all event types (historical view)", value=False, key="show_all_history")
    if available_types:
        if show_all:
            for event_type in available_types:
                show_event_type(event_type, patient_filter, events_by_type, example_team_code)
        else:
            if st.session_state.get("event_type_choice") not in available_types:
                st.session_state.event_type_choice = available_types[0]
            selected = st.selectbox(
                "Data type to explore", available_types,
                format_func=lambda kind: f"{EVENT_DEFS[kind]['title']} — {kind}",
                key="event_type_choice",
            )
            show_event_type(selected, patient_filter, events_by_type, example_team_code)
    else:
        st.info("No received event types match the selected history. Uncheck the active-types filter to see API examples.")

    st.divider()
    st.header("Raw stream inspector")
    # Rendering the raw JSON table is opt-in, to avoid repeated serialization
    # of 100 records for every student every five seconds.
    if st.checkbox("Show recent raw events", value=False, key="raw_inspector"):
        recent = [ev for ev in reversed(event_log)
                  if patient_filter == "All patients" or ev.get("patient_id") == patient_filter][:100]
        if recent:
            rows = [{
                "event_time": ev.get("event_time"),
                "available_at": ev.get("available_at"),
                "patient_id": ev.get("patient_id"),
                "event_type": ev.get("event_type"),
                "quality": (ev.get("quality") or {}).get("status"),
                "payload": json.dumps(ev.get("payload"), ensure_ascii=False),
            } for ev in recent]
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        else:
            st.info("No retained events match this selection.")

    with st.expander("Connection diagnostics", expanded=bool(state["error"])):
        st.write("Live SSE connected:", state["connected"])
        st.write("Current delivery mode:", state["mode"])
        st.write("SSE error:", state["sse_error"] or "None")
        st.write("REST error:", state["rest_error"] or "None")
        st.write("REST event-type requests completed:", state["rest_types_loaded"])
        st.write("Replay records processed:", state["replay_processed"])
        st.write("Dashboard key available:", state["team_created"])
        st.write("Dashboard key source:", state["key_source"])
        st.write("Last connection stage:", state["connection_stage"])
        st.write("Last HTTP error status:", state["last_http_status"] or "None")
        st.write("Background thread alive:", state["thread_alive"])
        st.write("Shared stream state:", state["phase"])
        st.write("Live viewers:", state["viewers"])
        st.write("Unique events received since this process started:", state["total_received"])
        st.write("Queue:", "None — events are written directly to bounded rolling buffers")
        st.write("Snapshot storage:", "Local + PostgreSQL" if state["database_configured"] else "Local (best effort on Community Cloud)")
        st.code(f"{BASE}/api/v1/team-streams/{{API_ISSUED_KEY}}/stream?backfill_hours={BACKFILL_HOURS}", language=None)
        st.caption(
            "This is the stream URL template, not a URL requiring a manually entered key. "
            "The dashboard uses the documented hold-ticket procedure and keeps its key private. "
            "REST also includes key=TEAM_KEY. If access fails, create a valid key on the Rahti "
            "website and set DIABETES_DASHBOARD_TEAM_KEY in Streamlit Secrets."
        )

    if not watching and (event_log or events_by_type):
        st.divider()
        # Preparing the export only on request avoids retaining large per-user
        # downloads during normal historical browsing.
        if st.button("Prepare retained history download", key="prepare_history"):
            st.download_button(
                "Download retained history JSON", data=manager.export(),
                file_name="sample_data.json", mime="application/json", key="download_history",
                on_click="ignore",
            )
            st.caption("Includes the latest and previous retained cycles. Only commit it to GitHub if the data is suitable for public sharing.")


dashboard()
