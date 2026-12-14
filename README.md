# Real-Time IoT Telemetry & Anomaly Detection Pipeline

A real-time IoT monitoring system designed to simulate an industrial sensor network, process incoming telemetry, detect abnormal behavior, and monitor device availability.

The project uses MQTT for communication, Python for stream processing, InfluxDB for time-series storage, and Grafana for monitoring. It also includes a custom web dashboard built with FastAPI and WebSocket for viewing sensor activity and alerts in real time.

No physical hardware is required. All sensors are simulated in software, while the architecture is designed to support integration with real IoT devices.

---

## Screenshots

### 1. Custom Live Dashboard

**URL:** `http://localhost:8000`

The custom dashboard provides a live overview of all three production lines. It displays device status, key metrics, temperature readings, and incoming anomaly and offline alerts.

Built with FastAPI, WebSocket, and Chart.js.

![Custom Live Dashboard](docs/dashboard.png)

### 2. Grafana Monitoring Dashboard

**URL:** `http://localhost:3000`

The Grafana dashboard provides a historical view of sensor activity. It includes separate time-series charts for temperature, humidity, and pressure, along with a table of recent anomaly alerts.

Both the InfluxDB data source and dashboard are provisioned automatically through configuration files.

![Grafana Dashboard](docs/grafana.png)

---

## Why Two Dashboards?

The project includes two dashboards because they serve different monitoring needs. Both use data from the same MQTT and InfluxDB pipeline, but they display it differently.

### Custom Live Dashboard — Real-Time Monitoring

- Keeps approximately the latest 2 minutes of data in memory (up to 60 readings per device).
- Displays raw sensor readings received every 2 seconds, without averaging.
- Updates the interface through WebSocket connections.
- Combines temperature readings from all three production lines into one live chart.
- Displays anomaly, offline, and recovery notifications as they occur.

This dashboard is intended for operators who need a quick view of current sensor activity.

### Grafana — Historical Monitoring

- Retrieves historical data from InfluxDB over a 15-minute window.
- Uses a 4-second mean aggregation (`aggregateWindow`) to produce smoother charts.
- Displays temperature, humidity, and pressure in separate panels.
- Includes a table of historical anomaly alerts.
- Uses dashboards and data sources configured entirely through provisioning files.

Grafana is intended for examining sensor behavior over time rather than following every individual reading.

**Why do the charts look different?**

Although both dashboards use the same underlying sensor data, their time windows and display methods are different. The custom dashboard shows raw readings from approximately the last 2 minutes, while Grafana uses a 15-minute window with 4-second averages.

The screenshots may also have been captured at different moments. These differences explain why the charts do not look exactly the same.

---

## Architecture

The pipeline is organized into several independent services, each responsible for a specific part of the system.

```text
                  [Sensor Simulator]
                   3 Production Lines
                          |
                          | MQTT JSON
                          | factory/line*/sensors
                          v
                 [Mosquitto MQTT Broker]
                          |
             +------------+------------+
             |            |            |
             v            v            v
         [Telegraf]  [Stream Processor] [FastAPI]
             |            |               |
             v            |               +-- REST API
         [InfluxDB]       |               +-- WebSocket
             |            |               +-- Live Dashboard
             |            |
             |            +-- Z-Score Detection
             |            +-- Offline Watchdog
             |            +-- Recovery Detection
             |                    |
             |                    v
             |              [MQTT Alerts]
             |              factory/alerts
             |                    |
             |                    v
             |                [Telegraf]
             |                    |
             |                    v
             |                [InfluxDB]
             |                    |
             v                    v
                  [Grafana Dashboard]
```

### Data Flow

1. The simulator generates telemetry for three independent production lines.
2. Sensor readings are published as JSON messages to the Mosquitto MQTT broker.
3. Telegraf collects incoming messages and writes sensor measurements to InfluxDB.
4. The Python stream processor analyzes incoming readings, detects anomalies, and monitors device availability.
5. Detected events are published back to MQTT as alert messages.
6. Telegraf collects these alerts and stores them in InfluxDB.
7. FastAPI provides REST endpoints and WebSocket connections for the custom live dashboard.
8. Grafana retrieves stored measurements and displays historical monitoring information.

---

## Key Features

### Sensor Simulation

Three simulated devices represent different operating conditions in an industrial environment:

- **`line1_sensor_01`** — Normal operation with sinusoidal temperature behavior and small random variations.
- **`line2_sensor_01`** — Periodic overheating events, with temperature spikes reaching approximately 37–42°C.
- **`line3_sensor_01`** — Periodic telemetry interruptions to simulate device disconnections and offline periods.

### Anomaly Detection

- Sliding-window Z-score analysis.
- Absolute threshold checks for abnormal readings.
- Detection of unusual temperature behavior.
- Real-time alert publishing through MQTT.

### Device Availability Monitoring

- Offline watchdog for detecting missing telemetry.
- Automatic device status tracking.
- Recovery detection when a device starts sending data again.
- MQTT notifications for offline and recovery events.

### Custom Web Dashboard

- Live sensor status cards for all three production lines.
- Real-time KPI counters.
- Combined temperature chart.
- Live anomaly and offline alert feed.
- WebSocket-based updates.
- Responsive web interface.

### REST API

- Device status and latest readings.
- Recent alert information.
- Historical sensor data from InfluxDB.
- Automatic Swagger/OpenAPI documentation.

### Monitoring and Infrastructure

- MQTT-based communication.
- InfluxDB time-series storage.
- Grafana dashboards provisioned through configuration files.
- Docker Compose orchestration.
- Container health checks.
- Environment-based configuration.
- Automated tests with pytest.
- GitHub Actions CI workflow.

---

## Technology Stack

| Component | Technology |
|---|---|
| Programming Language | Python |
| Message Broker | Eclipse Mosquitto |
| Messaging Protocol | MQTT |
| Data Collection | Telegraf |
| Time-Series Database | InfluxDB 2.7 |
| Stream Processing | Python, paho-mqtt |
| Backend | FastAPI |
| Real-Time Communication | WebSocket |
| Frontend | HTML, CSS, JavaScript |
| Charts | Chart.js |
| Monitoring | Grafana 11 |
| Containerization | Docker, Docker Compose |
| Testing | pytest |
| CI/CD | GitHub Actions |

---

## Project Structure

```text
iot-sensor-dashboard/
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── api/
│   ├── main.py
│   └── static/
│       └── index.html
│
├── docs/
│   ├── dashboard.png
│   └── grafana.png
│
├── grafana/
│   └── provisioning/
│       ├── datasources/
│       │   └── influxdb.yml
│       └── dashboards/
│           ├── provider.yml
│           └── iot-dashboard.json
│
├── mosquitto/
│   └── mosquitto.conf
│
├── processor/
│   └── anomaly_detector.py
│
├── simulator/
│   └── simulator.py
│
├── telegraf/
│   └── telegraf.conf
│
├── tests/
│   └── test_pipeline.py
│
├── .dockerignore
├── .env.example
├── .gitignore
├── Dockerfile.python
├── docker-compose.yml
├── requirements.txt
└── LICENSE
```

---

## Getting Started

### Prerequisites

Make sure you have the following installed:

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) with Docker Compose v2.
- [Python 3.9+](https://www.python.org/downloads/).
- [Git](https://git-scm.com/).

### 1. Clone the Repository

```bash
git clone https://github.com/parwiz-abdulhameed/iot-sensor-dashboard.git
cd iot-sensor-dashboard
```

### 2. Configure Environment Variables

Create your local environment file from the example.

**Windows (PowerShell):**

```powershell
Copy-Item .env.example .env
```

**Linux / macOS:**

```bash
cp .env.example .env
```

Open `.env` and configure the required values if necessary.

Keep your actual `.env` file private. Do not commit credentials or secrets to GitHub.

### 3. Start the Infrastructure

Build and start all Docker services:

```bash
docker compose up -d --build
```

Check the running containers:

```bash
docker compose ps
```

To follow service logs:

```bash
docker compose logs -f
```

### 4. Set Up the Python Environment

Create a virtual environment:

```bash
python -m venv venv
```

Activate it on Windows PowerShell:

```powershell
.\venv\Scripts\Activate.ps1
```

On Linux / macOS:

```bash
source venv/bin/activate
```

Install the required Python packages:

```bash
pip install -r requirements.txt
```

### 5. Start the Sensor Simulator

Run the simulator:

```bash
python simulator/simulator.py
```

The simulator will begin publishing telemetry from all three production lines to the MQTT broker.

The stream processor and other infrastructure services run independently through Docker Compose.

### 6. Access the Interfaces

Once the services are running, the following interfaces should be available:

| Service | URL |
|---|---|
| Custom Live Dashboard | http://localhost:8000 |
| Swagger API Documentation | http://localhost:8000/docs |
| Grafana Dashboard | http://localhost:3000 |
| InfluxDB UI | http://localhost:8086 |

For Grafana, navigate to **Dashboards → IoT → IoT Sensor Dashboard**.

---

## API Endpoints

The FastAPI backend provides the following endpoints:

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/` | Serves the custom live dashboard. |
| `GET` | `/api/health` | Checks backend service health. |
| `GET` | `/api/devices` | Returns current device status and latest readings. |
| `GET` | `/api/alerts` | Returns recent in-memory alerts. |
| `GET` | `/api/history/{device_id}?minutes=5` | Retrieves historical telemetry from InfluxDB, with an in-memory fallback. |
| `WS` | `/ws/live` | Streams live sensor readings and alert events. |

Interactive API documentation is available at:

`http://localhost:8000/docs`

---

## Running Tests

The project includes a pytest test suite for checking the pipeline components.

With the Python virtual environment activated, run:

```bash
pytest -v
```

---

## Useful Docker Commands

Stop all services:

```bash
docker compose down
```

Rebuild and restart the services:

```bash
docker compose up -d --build
```

View logs for a specific service:

```bash
docker compose logs -f processor
```

Check container status:

```bash
docker compose ps
```

---

## Future Improvements

Some possible directions for extending the project include:

- Connecting physical ESP32 or Arduino-based sensors.
- Adding authentication and user roles to the monitoring dashboard.
- Supporting more production lines and sensor types.
- Introducing configurable anomaly detection thresholds.
- Adding notifications through external messaging services.
- Expanding historical analysis and reporting capabilities.

---

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.

---

## Author

**Parwiz Abdul Hameed**

Computer Engineer

GitHub: [@parwiz-abdulhameed](https://github.com/parwiz-abdulhameed)