import json
import math
import random
import time
import paho.mqtt.client as mqtt

BROKER = "localhost"
PORT = 1883

DEVICES = [
    {"id": "line1_sensor_01", "line": "line1", "topic": "factory/line1/sensors"},
    {"id": "line2_sensor_01", "line": "line2", "topic": "factory/line2/sensors"},
    {"id": "line3_sensor_01", "line": "line3", "topic": "factory/line3/sensors"},
]


def build_payload(device, t):
    base_temp = 25 + 4 * math.sin(t / 10)
    humidity = 50 + 8 * math.sin(t / 15 + 1) + random.uniform(-1.5, 1.5)
    pressure = 1013 + 2.5 * math.sin(t / 20 + 2) + random.uniform(-0.3, 0.3)
    temp = base_temp + random.uniform(-0.4, 0.4)

    # line2: periyodik olarak ani sıcaklık fırlaması (spike / overheating)
    if device["line"] == "line2":
        cycle = t % 30
        if 18 <= cycle <= 22:
            temp += random.uniform(12.0, 16.0)  # 37-42°C bandına çıkar
        elif 23 <= cycle <= 25:
            temp += random.uniform(5.0, 8.0)

    return {
        "device_id": device["id"],
        "line": device["line"],
        "timestamp": int(time.time()),
        "temperature": round(temp, 2),
        "humidity": round(humidity, 2),
        "pressure": round(pressure, 2),
        "sensor_status": "online",
    }


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(BROKER, PORT)

    print(f"Connected to MQTT Broker at {BROKER}:{PORT}")
    print("Simulating 3 production lines: line1 (normal), line2 (spikes), line3 (offline drops)\n")

    t = 0
    while True:
        # line3: periyodik olarak 16 saniyelik veri kesintisi (offline simülasyonu)
        line3_offline = (t % 40) >= 20 and (t % 40) <= 27

        for device in DEVICES:
            if device["line"] == "line3" and line3_offline:
                print(f"[OFFLINE] {device['id']} is not publishing (simulated dropout)")
                continue

            payload = build_payload(device, t)
            client.publish(device["topic"], json.dumps(payload))
            print(f"Published [{device['line']}]: {payload}")

        print("-" * 70)
        t += 1
        time.sleep(2)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nSimulator stopped.")