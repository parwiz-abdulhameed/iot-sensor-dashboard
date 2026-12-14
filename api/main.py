import asyncio
import json
import os
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import paho.mqtt.client as mqtt
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from influxdb_client import InfluxDBClient

MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
INFLUX_URL = os.getenv("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "my-super-secret-token")
INFLUX_ORG = os.getenv("INFLUX_ORG", "iot-org")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "sensor-data")

SENSOR_TOPIC = "factory/+/sensors"
ALERT_TOPIC = "factory/alerts"

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

# In-memory state for fast access & WebSocket streaming
latest_readings = {}               # device_id -> reading dict
device_history = {}                # device_id -> deque of readings
recent_alerts = deque(maxlen=100)  # newest alerts
device_status = {}                 # device_id -> "online" | "offline"
main_loop = None


class ConnectionManager:
    def __init__(self):
        self.active_connections = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        dead = []
        for ws in self.active_connections:
            try:
                await ws.send_text(json.dumps(message))
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()


def on_mqtt_connect(client, userdata, flags, reason_code, properties=None):
    if reason_code == 0:
        print("[API] Connected to MQTT broker")
        client.subscribe(SENSOR_TOPIC)
        client.subscribe(ALERT_TOPIC)
        print(f"[API] Subscribed to {SENSOR_TOPIC} and {ALERT_TOPIC}")


def on_mqtt_message(client, userdata, msg):
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except Exception:
        return

    if msg.topic.startswith("factory/") and msg.topic.endswith("/sensors"):
        device_id = data.get("device_id")
        if not device_id:
            return

        device_status[device_id] = "online"
        latest_readings[device_id] = data
        if device_id not in device_history:
            device_history[device_id] = deque(maxlen=120)
        device_history[device_id].append(data)

        event = {"type": "sensor", "data": data}
    elif msg.topic == ALERT_TOPIC:
        recent_alerts.appendleft(data)
        device_id = data.get("device_id")
        alert_type = data.get("alert_type")
        if device_id:
            if alert_type == "sensor_offline":
                device_status[device_id] = "offline"
            elif alert_type == "sensor_recovered":
                device_status[device_id] = "online"

        event = {"type": "alert", "data": data}
    else:
        return

    if main_loop is not None:
        asyncio.run_coroutine_threadsafe(manager.broadcast(event), main_loop)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global main_loop
    main_loop = asyncio.get_running_loop()

    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    mqtt_client.on_connect = on_mqtt_connect
    mqtt_client.on_message = on_mqtt_message
    mqtt_client.connect(MQTT_BROKER, MQTT_PORT)
    mqtt_client.loop_start()

    yield

    mqtt_client.loop_stop()
    mqtt_client.disconnect()


app = FastAPI(
    title="IoT Telemetry & Anomaly API",
    description="Real-time telemetry, alert feed and historical queries for the IoT sensor pipeline.",
    version="1.0.0",
    lifespan=lifespan,
)

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
def serve_dashboard():
    index_path = STATIC_DIR / "index.html"
    if not index_path.exists():
        raise HTTPException(status_code=404, detail="Dashboard file not found")
    return FileResponse(str(index_path))


@app.get("/api/health")
def health():
    return {"status": "ok", "timestamp": int(datetime.now(timezone.utc).timestamp())}


@app.get("/api/devices")
def get_devices():
    devices = []
    all_ids = sorted(set(list(latest_readings.keys()) + list(device_status.keys())))
    for device_id in all_ids:
        devices.append({
            "device_id": device_id,
            "status": device_status.get(device_id, "offline"),
            "latest": latest_readings.get(device_id),
        })
    return {"devices": devices}


@app.get("/api/alerts")
def get_alerts():
    return {"alerts": list(recent_alerts)}


@app.get("/api/history/{device_id}")
def get_history(device_id: str, minutes: int = 5):
    minutes = max(1, min(minutes, 60))

    try:
        client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
        query_api = client.query_api()
        flux = f'''
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: -{minutes}m)
  |> filter(fn: (r) => r._measurement == "sensor_raw")
  |> filter(fn: (r) => r.device_id == "{device_id}")
  |> keep(columns: ["_time", "_field", "_value", "device_id", "line"])
  |> pivot(rowKey: ["_time", "device_id", "line"], columnKey: ["_field"], valueColumn: "_value")
'''
        tables = query_api.query(flux, org=INFLUX_ORG)
        points = []
        for table in tables:
            for record in table.records:
                vals = record.values
                points.append({
                    "timestamp": int(vals["_time"].timestamp()),
                    "temperature": vals.get("temperature"),
                    "humidity": vals.get("humidity"),
                    "pressure": vals.get("pressure"),
                })
        client.close()
        if points:
            return {"device_id": device_id, "source": "influxdb", "points": points}
    except Exception as exc:
        print(f"[API] InfluxDB history query failed, falling back to memory: {exc}")

    # Fallback to in-memory history if InfluxDB is empty/unavailable
    mem_points = []
    for r in device_history.get(device_id, []):
        mem_points.append({
            "timestamp": r.get("timestamp"),
            "temperature": r.get("temperature"),
            "humidity": r.get("humidity"),
            "pressure": r.get("pressure"),
        })
    return {"device_id": device_id, "source": "memory", "points": mem_points}


@app.websocket("/ws/live")
async def websocket_live(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        # Send initial snapshot immediately
        snapshot = {
            "type": "snapshot",
            "devices": [
                {
                    "device_id": d_id,
                    "status": device_status.get(d_id, "offline"),
                    "latest": latest_readings.get(d_id),
                }
                for d_id in sorted(set(list(latest_readings.keys()) + list(device_status.keys())))
            ],
            "alerts": list(recent_alerts)[:20],
        }
        await websocket.send_text(json.dumps(snapshot))

        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception:
        manager.disconnect(websocket)