# ⚡ Grid Telemetry Streaming

**Real-time telemetry for Colombia's power grid: a physics-based substation simulator, Kafka (local) and Kinesis (AWS) transport, and Spark Structured Streaming that detects grid events as they happen.**

> 🚧 Work in progress. This README grows phase by phase.

## Run it locally

Requires Docker Desktop and Python 3.10+. The stack is sized for an 8 GB laptop.

```bash
docker compose up -d kafka grafana      # broker + dashboards
docker compose run --rm kafka-init      # create topics
pip install -e ".[dev]"
pytest                                  # unit tests
pytest -m integration                   # end-to-end checks against the running broker
docker compose --profile test run --rm tests   # same checks from inside Docker (any OS)
```

| Topic | Partitions | Content |
|---|---|---|
| `telemetry` | 6 | One reading per device per second, keyed by substation |
| `alerts` | 3 | Events detected by the stream processor |
| `ground-truth` | 1 | Labels of the events the simulator injected, used to score detection |

Grafana: http://localhost:3000

## Data and standards

Colombia only. Hourly demand comes from XM (the grid operator); frequency and voltage limits come from CREG regulation (Código de Redes); transformer thermal behaviour follows IEC 60076-7. Second-by-second substation measurements are not public in Colombia, so the telemetry is **simulated** on top of those real inputs, and every injected event is labelled so detection can be measured.

## License

MIT
