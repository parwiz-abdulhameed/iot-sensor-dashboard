import json
import os
import statistics
import time
from collections import deque
from threading import Lock, Thread

import paho.mqtt.client as mqtt

# Configuration via environment variables (works both locally and in Docker)
MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
SENSOR_TOPIC = "factory/+/sensors"
ALERT_TOPIC = "factory/alerts"

WINDOW_SIZE = int(os.getenv("WINDOW_SIZE", "10"))
MIN_SAMPLES = 5
Z_SCORE_THRESHOLD = float(os.getenv("Z_SCORE_THRESHOLD", "2.5"))
ABS_TEMP_THRESHOLD = float(os.getenv("ABS_TEMP_THRESHOLD", "35.0"))
OFFLINE_TIMEOUT = float(os.getenv("OFFLINE_TIMEOUT", "8.0"))
ALERT_COOLDOWN = float(os.getenv("ALERT_COOLDOWN", "15.0"))

# In-memory state per device
history = {}          # device_id -> deque of recent temperatures
last_seen = {}        # device_id -> unix timestamp
is_offline = {}       # device_id -> bool
last_alert_time = {}  # (device_id, alert_type) -> unix timestamp

state_lock = Lock()


def now_ts():
    return int(time.time())


def can_send_alert(device_id, alert_type):
    key = (device_id, alert_type)
    current = time.time()
    last = last_alert_time.get(key, 0)
    if current - last >= ALERT_COOLDOWN:
        last_alert_time[key] = current
        return True
    return False


def publish_alert(client, device_id, alert_type, severity, message, extra=None):
    if not can_send_alert(device_id, alert_type):
        return

    payload = {
        "device_id": device_id,
        "alert_type": alert_type,
        "severity": severity,
        "timestamp": now_ts(),
        "message": message,
    }
    if extra:
        payload.update(extra)

    client.publish(ALERT_TOPIC, json.dumps(payload))
    print(f"[ALERT] {device_id} | {alert_type} ({severity}): {message}")


def on_connect(client, userdata, flags, reason_code, properties=None):
    if reason_code == 0:
        print(f"[PROCESSOR] Connected to MQTT Broker at {MQTT_BROKER}:{MQTT_PORT}")
        client.subscribe(SENSOR_TOPIC)
        print(f"[PROCESSOR] Subscribed to {SENSOR_TOPIC}")
    else:
        print(f"[PROCESSOR] Failed to connect, reason code: {reason_code}")


def on_message(client, userdata, msg):
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except Exception as exc:
        print(f"[PROCESSOR] Invalid JSON received: {exc}")
        return

    device_id = data.get("device_id")
    temperature = data.get("temperature")

    if not device_id or temperature is None:
        return

    current_time = time.time()

    with state_lock:
        last_seen[device_id] = current_time

        # If the device was previously offline, emit a recovery alert
        if is_offline.get(device_id, False):
            is_offline[device_id] = False
            publish_alert(
                client,
                device_id,
                "sensor_recovered",
                "info",
                "Sensor resumed publishing telemetry",
            )

        if device_id not in history:
            history[device_id] = deque(maxlen=WINDOW_SIZE)

        temps = history[device_id]

        # Calculate anomaly using Z-score on the sliding window
        z_score = 0.0
        is_spike = False

        if len(temps) >= MIN_SAMPLES:
            mean = statistics.mean(temps)
            stdev = statistics.stdev(temps)
            if stdev > 0:
                z_score = (temperature - mean) / stdev
            if z_score >= Z_SCORE_THRESHOLD or temperature >= ABS_TEMP_THRESHOLD:
                is_spike = True

        if is_spike:
            publish_alert(
                client,
                device_id,
                "temperature_spike",
                "critical",
                f"Anomalous temperature detected: {temperature}°C (z-score={z_score:.2f})",
                extra={
                    "temperature": temperature,
                    "z_score": round(z_score, 2),
                },
            )

        temps.append(temperature)


def watchdog_loop(client):
    """Detects devices that stop sending telemetry (offline watchdog)."""
    while True:
        time.sleep(1.0)
        current = time.time()

        with state_lock:
            for device_id, seen_at in list(last_seen.items()):
                if current - seen_at > OFFLINE_TIMEOUT and not is_offline.get(device_id, False):
                    is_offline[device_id] = True
                    publish_alert(
                        client,
                        device_id,
                        "sensor_offline",
                        "warning",
                        f"No telemetry received for more than {OFFLINE_TIMEOUT:.0f}s",
                    )


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT)

    watchdog = Thread(target=watchdog_loop, args=(client,), daemon=True)
    watchdog.start()

    print("[PROCESSOR] Anomaly detector is running...")
    client.loop_forever()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n[PROCESSOR] Stopped.")