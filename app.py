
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


@st.cache_resource
def get_manager(database_url):
    return StreamManager(database_url)


def python_sse_example(event_type):
    return f'''import json
import re
from pathlib import Path
from urllib.parse import quote

import requests
from sseclient import SSEClient

BASE = "{BASE}"
TEAM_CODE = "team123"  # Choose your own letters/numbers, - or _.
EXISTING_TEAM_KEY = ""  # Optional: reuse a real key from your group.

# Register automatically on first use; remember the real API key locally.
# TEAM_CODE is your chosen identifier, not the server-issued TEAM_KEY.
if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{{0,31}}", TEAM_CODE):
    raise ValueError("Choose a team code of 1-32 letters/numbers, - or _.")

key_dir = Path.home() / ".diabetes-api-explorer"
key_file = key_dir / (TEAM_CODE + ".key")

if EXISTING_TEAM_KEY.strip():
    TEAM_KEY = EXISTING_TEAM_KEY.strip()
elif key_file.is_file():
    TEAM_KEY = key_file.read_text(encoding="utf-8").strip()
else:
    TEAM_KEY = ""

if not TEAM_KEY:
    config = {{
        "team_name": "Student " + TEAM_CODE,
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
    registration = requests.post(
        f"{{BASE}}/api/v1/team-streams", json=config, timeout=30
    )
    registration.raise_for_status()
    TEAM_KEY = registration.json()["team_key"]
    if not isinstance(TEAM_KEY, str) or not TEAM_KEY:
        raise ValueError("API did not return a usable team key")
    key_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Keep this key outside the project repository; do not commit it.
    key_file.touch(mode=0o600, exist_ok=True)
    key_file.write_text(TEAM_KEY, encoding="utf-8")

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


def javascript_sse_example(event_type):
    return f'''const BASE = "{BASE}";
const TEAM_CODE = "team123"; // Choose your own letters/numbers, - or _.
const EXISTING_TEAM_KEY = ""; // Optional: reuse a real key from your group.

// Register automatically on first use. Remember the server-issued key
// in this browser session; TEAM_CODE itself is not a valid API key.
async function getTeamKey() {{
  if (!/^[A-Za-z0-9][A-Za-z0-9_-]{{0,31}}$/.test(TEAM_CODE)) {{
    throw new Error("Choose a team code of 1-32 letters/numbers, - or _.");
  }}
  if (EXISTING_TEAM_KEY.trim()) return EXISTING_TEAM_KEY.trim();
  const storageKey = `diabetes-api:${{BASE}}:${{TEAM_CODE}}`;
  try {{
    const saved = sessionStorage.getItem(storageKey);
    if (saved) return saved;
  }} catch (error) {{
    // Browser storage may be unavailable; continue without caching.
  }}

  const response = await fetch(`${{BASE}}/api/v1/team-streams`, {{
    method: "POST",
    headers: {{"Content-Type": "application/json"}},
    body: JSON.stringify({{
      team_name: "Student " + TEAM_CODE,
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


def rest_example(event_type, patient_id):
    encoded = quote(patient_id, safe="")
    return f'''# Historical REST endpoint for this same event type:
# GET {BASE}/api/v1/patients/{encoded}/events?event_types={event_type}&limit=100&view=full

# Python example:
import requests

BASE = "{BASE}"
PATIENT_ID = "{patient_id}"
