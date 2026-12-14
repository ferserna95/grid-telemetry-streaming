# ⚡ Grid Telemetry Streaming

**Real-time telemetry for Colombia's power grid: a physics-based substation simulator, Kafka (local) and Kinesis (AWS) transport, and Spark Structured Streaming that detects grid events as they happen.**

📊 **[Live dashboard](https://ferserna95.github.io/grid-telemetry-streaming/)**: one complete run of the pipeline, and how well the detection does.

[![CI](https://github.com/ferserna95/grid-telemetry-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/ferserna95/grid-telemetry-streaming/actions/workflows/ci.yml)
[![Weekly pipeline run](https://github.com/ferserna95/grid-telemetry-streaming/actions/workflows/pages.yml/badge.svg)](https://github.com/ferserna95/grid-telemetry-streaming/actions/workflows/pages.yml)

## At a glance

```mermaid
%%{init: {'theme': 'default'}}%%
flowchart LR
    XM["XM demand + CREG limits"] --> SIM["Substation simulator<br/>10 substations, 1 reading/s"]
    SIM -- "JSON Schema contracts" --> K[("Kafka<br/>telemetry · ground-truth")]
    SIM -. "same messages" .-> KIN[("Kinesis<br/>tested on moto")]
    K --> SS["Spark Structured Streaming<br/>event-time windows, CREG rules"]
    SS --> ICE[("Apache Iceberg<br/>local or S3 + Glue")]
    SS --> AL[("Kafka: alerts")]
    SS --> PG[("Postgres")] --> GF["Grafana, live"]
    ICE --> ATH["Athena"]
    ICE --> WEB["GitHub Pages dashboard,<br/>rebuilt weekly"]
```

* **Detection, measured against labels:** 221 of 221 injected grid events detected with no false alarm over 24 simulated hours; 77 % on a scenario built to break the rules, still with no false alarm ([details](#detection-quality)).
* **Delivery guarantees, tested against a real broker:** idempotent producer, at-least-once consumer into an idempotent sink, dead-letter topic; a consumer killed mid-batch ends with exactly the readings that were published.
* **Runs every week, in public:** a GitHub Actions workflow runs the whole pipeline on a fresh seed and publishes the [dashboard](https://ferserna95.github.io/grid-telemetry-streaming/); it fails if one event is missed or one alert is false.
* **Runs on AWS:** Terraform creates S3, Glue and Athena, the pipeline writes Iceberg tables there, Athena checks them, and everything is destroyed in the same run ([results](#on-aws)).
* **Colombian grid:** demand and inertia from XM data, limits from CREG regulation, physics checked by the tests.

**Stack:** Python · Apache Kafka (KRaft) · Spark Structured Streaming · Apache Iceberg · PostgreSQL · Grafana · Docker Compose · Terraform · AWS (S3, Glue Data Catalog, Athena, IAM with OIDC; Kinesis client) · GitHub Actions · pytest.

## Run it locally

Requires Docker Desktop and Python 3.10+. The stack is sized for an 8 GB laptop.

```bash
docker compose up -d kafka postgres grafana   # broker, serving layer, dashboards
docker compose run --rm kafka-init      # create topics
pip install -e ".[dev]"
pytest                                  # unit tests
pytest -m integration                   # end-to-end checks against the running broker
docker compose --profile test run --rm tests   # same checks from inside Docker (any OS)
```

| Topic | Partitions | Content |
|---|---|---|
| `telemetry` | 6 | One reading per device per second, keyed by substation |
| `alerts` | 3 | Alerts from the stream processor, keyed by scope (substation or `SIN`) |
| `ground-truth` | 1 | Labels of the events the simulator injected, used to score detection |
| `telemetry-dlq` | 1 | Dead letters: messages a consumer could not parse or validate, with the reason in the headers |

Grafana: http://localhost:3000

## The simulator

Ten synthetic transmission substations (2 × 500 kV, 4 × 230 kV, 4 × 115 kV) report one reading per second:
voltage, active and reactive power, current, transformer loading, frequency and breaker state.

```bash
python -m gridtelemetry.producer --minutes 10 --speed 10   # 10 simulated minutes in 1 real minute
```

| Input | Where it comes from |
|---|---|
| Demand, hour by hour | Average week of **XM** system demand, Jan 2024 - Nov 2026 ([`data/xm_week_profile.csv`](data/xm_week_profile.csv), built by [`scripts/build_profiles.py`](scripts/build_profiles.py)) |
| Kinetic energy of the grid, hour by hour | Same XM data through the inertia model of [power-system-stability](https://github.com/ferserna95/power-system-stability) |
| Frequency and voltage limits | **CREG Resolution 025 of 1995** (Código de Redes), Operation Code 5.1: 59.80-60.20 Hz in normal operation, never below 57.5 Hz in transients; 90-110 % of nominal voltage at 115/230 kV and 90-105 % at 500 kV; no transformer overloads ([`limits.py`](src/gridtelemetry/limits.py)) |

<img alt="One simulated hour: frequency drop after a 443 MW trip, voltage and loading events, two breaker openings" src="docs/figures/simulated_hour.png">

**Frequency** follows the swing equation of one aggregated machine, `M·dΔf/dt = −ΔP_lost + P_primary + P_secondary − D·Δf`, with `M = 2·E_k/f0` taken from the hourly kinetic energy. Governor response, load damping and AGC use typical textbook values (Kundur, 1994), not regulatory ones. Losing 450 MW at mid-morning inertia gives an initial RoCoF of −0.33 Hz/s, a nadir near 59.4 Hz about 3 s later, and a return to the normal band within a minute.

**Events** are injected at random and published as labels on `ground-truth`, so detection can be scored later:

| Event | Scope | What the telemetry shows |
|---|---|---|
| `generation_trip` | whole grid | 250-600 MW lost: frequency drop, nadir and recovery |
| `undervoltage` / `overvoltage` | one substation | voltage outside the CREG band for 2-10 minutes |
| `overload` | one substation | transformer loading 105-125 % for 10-30 minutes |
| `breaker_open` | one 115 kV substation | breaker open, power and current at zero; losing that load pushes frequency up, reconnecting it pulls it down |

The test suite checks the physics: the initial RoCoF matches `ΔP·f0 / 2E_k`, the quasi-steady deviation matches the primary response, the worst trip at the lowest inertia of the week stays above 57.5 Hz, normal operation never leaves the CREG bands, and `I = S / (√3·V)` holds for every reading.

## Delivery guarantees

**Data contracts.** Every message has a JSON Schema ([`telemetry`](src/gridtelemetry/schemas/telemetry.schema.json), [`ground-truth`](src/gridtelemetry/schemas/ground_truth.schema.json)): types, units, voltage levels, Colombian local time. The producer refuses to publish a message that breaks it.

**Producer.** Idempotent with `acks=all`: retries cannot create duplicates or reorder a substation's readings.

**Consumer** ([`consumer.py`](src/gridtelemetry/consumer.py)) archives the stream into SQLite, at least once, into an idempotent sink:

1. read a batch with auto-commit off;
2. validate each message; anything broken goes to `telemetry-dlq` with the reason and its original topic/partition/offset;
3. write the valid readings in one transaction, keyed by `(run_id, substation, epoch_ms)`;
4. only then commit the offsets.

```bash
python -m gridtelemetry.consumer --db data/telemetry.sqlite
```

**Tested against the real broker:** the archiver is killed after writing a batch but before committing it, then restarted in the same consumer group. The batch is read twice, the key absorbs the replay, and the archive ends with exactly the 3,000 readings that were published, consumer lag 0, and the three malformed messages in the dead-letter topic ([`test_kafka_delivery.py`](tests/test_kafka_delivery.py)).

## Stream processing (Spark Structured Streaming)

[`streaming/job.py`](src/gridtelemetry/streaming/job.py) reads Kafka and runs four queries, each with its own checkpoint, so a restart resumes where it stopped:

| Query | Output | Write |
|---|---|---|
| `raw` | every reading → Iceberg `lake.grid.telemetry_raw` | Iceberg streaming sink (exactly once) |
| `minute` | 1-minute aggregates per substation → `lake.grid.telemetry_1min`; the alerts they fire → `lake.grid.alerts` and topic `alerts` | `MERGE` on the key (idempotent); alerts carry a deterministic `alert_id` |
| `quarter` | 15-minute aggregates → `lake.grid.telemetry_15min` | Iceberg streaming sink |
| `labels` | the injected-event labels (topic `ground-truth`) → `lake.grid.ground_truth` | `MERGE` on the key |

Windows are on **event time** with a 30 s watermark. The Iceberg tables live in a local folder (`data/warehouse`, Hadoop catalog); on AWS the same tables go to S3.

```bash
docker compose --profile spark up -d spark                       # runs continuously, a micro-batch every 10 s
docker compose --profile spark run --rm spark pytest -m spark    # rule tests + end-to-end pipeline
```

**Detection rules** ([`transforms.py`](src/gridtelemetry/streaming/transforms.py)), evaluated per substation and minute:

| Alert | Fires when | Limit from |
|---|---|---|
| `undervoltage` / `overvoltage` | voltage outside the band for ≥ 45 s of the minute | CREG 025/1995: 0.90-1.10 pu (115/230 kV), 0.90-1.05 pu (500 kV) |
| `overload` | loading above 100 % for ≥ 45 s of the minute | CREG 025/1995: no transformer overloads |
| `breaker_open` | breaker open for ≥ 10 s of the minute | breaker state |
| `generation_trip` | grid frequency below 59.75 Hz | calibrated: the smallest modelled trip reaches 59.71 Hz; reconnecting the largest 115 kV load never goes below 59.81 Hz |

**Tested:** on batch DataFrames, each injected event is detected inside its own window and a quiet hour raises nothing. End to end against Kafka: 20 simulated minutes (12,000 readings) arrive in the raw table, all 190 closed minute windows are written, every closed event is detected with no false alarm, the alerts table matches the `alerts` topic, and a restart from the checkpoints writes nothing twice.

**What the tests caught.** With a per-batch cap (`maxOffsetsPerTrigger`), Spark splits each batch between partitions by backlog, not by event time. While catching up, one partition ran minutes ahead, pushed the watermark forward, and the other partitions' windows were dropped as late (50 of 190 written). The job now reads the backlog without a cap unless asked, and the end-to-end test reads only its own run.

## Detection quality

Scored against the ground-truth labels over 24 simulated hours per scenario ([full results](docs/evaluation/evaluation.md), [`metrics.json`](docs/evaluation/metrics.json)), with the same Spark code that runs on the stream:

* **standard**: clear violations, the events the simulator publishes by default;
* **hard**: events just past the CREG limits, short events and small trips, built to find where the rules fail.

| Event | Standard: detected | Hard: detected (recall) | False alarms, both |
|---|---:|---:|---:|
| `undervoltage` | 34/34 | 28/36 (78 %) | 0 |
| `overvoltage` | 39/39 | 27/40 (68 %) | 0 |
| `overload` | 56/56 | 44/52 (85 %) | 0 |
| `breaker_open` | 35/35 | 18/22 (82 %) | 0 |
| `generation_trip` | 57/57 | 26/35 (74 %) | 0 |
| **all** | **221/221** | **143/185 (77 %)** | **0** |

Precision is 100 % in both scenarios (2,084 alerts, none outside an event). The misses in the hard scenario are the limits of the rules, not noise:

![Where detection breaks](docs/figures/detection_limits.png)

* **Short events.** Voltage and loading rules need 45 s out of limits inside one minute, so events shorter than about 90 s are often missed (an 80 s event split across two minutes may not reach 45 s in either). Breaker openings under about 15 s are missed the same way.
* **Small trips.** Losing less than about 150 MW keeps frequency inside the CREG band (above 59.80 Hz): a frequency threshold cannot see it. From about 200 MW every trip is caught.
* **Readings right at the limit.** An overvoltage of 1.101 pu against a 1.10 pu limit dips below the limit part of the time because of measurement noise.

**How fast.** Two delays add up:

| Delay | Median | What sets it |
|---|---:|---|
| Time to detect, in event time (standard) | 63 s | 1-minute windows: an alert exists only when its minute closes |
| Pipeline delay, live: minute closes → alert in Kafka | 66 s | 30 s watermark + one micro-batch to advance it + one to emit the window |

The pipeline delay was measured on a live run (simulator at real time, streaming job in Docker): 102 s with a micro-batch every 30 s, 66 s every 10 s, which is now the default ([`measure_latency.py`](scripts/measure_latency.py), [`latency.json`](docs/evaluation/latency.json)). Shorter triggers commit to Iceberg more often, so the tables collect more small files; compaction (below, On AWS) merges them.

```bash
docker compose --profile spark run --rm spark python -m gridtelemetry.streaming.evaluate --hours 24
python scripts/plot_evaluation.py
```

## Dashboards

Two views of the same pipeline:

| | Where | Data | For |
|---|---|---|---|
| **Grafana** | http://localhost:3000, local | live: refreshes every 10 s | watching the stream as it runs |
| **Static dashboard** | [GitHub Pages](https://ferserna95.github.io/grid-telemetry-streaming/) | one complete run, rebuilt every Monday | anyone, without running anything |

**Grafana** reads a Postgres serving layer. The `minute` and `labels` queries upsert each micro-batch's 1-minute aggregates, alerts and event labels into Postgres (`ON CONFLICT DO NOTHING`, so replayed batches change nothing); Iceberg keeps the full history. The dashboard is provisioned from code ([`build_grafana_dashboard.py`](scripts/build_grafana_dashboard.py)) and shows system frequency, voltage and loading per substation against the CREG limits, every injected event with whether it was detected and how long it took, and the latest alerts.

```bash
docker compose up -d kafka postgres grafana && docker compose run --rm kafka-init
docker compose --profile spark up -d spark
docker compose --profile spark run --rm --no-deps spark python -m gridtelemetry.producer --minutes 10 --speed 1 --events-per-hour 40
```

**The static dashboard** is rebuilt every Monday by a [workflow](.github/workflows/pages.yml) that runs the whole pipeline on a GitHub Actions machine: Kafka in Docker, an hour of simulated telemetry (a new seed each week), the Spark streaming job over exactly that run, Iceberg tables, and scoring against the injected events. The run fails, and the page keeps the previous run, if any event is missed or any alert is false. The page links to the run that produced it, where the logs, a summary and the exported data ([`snapshot.py`](src/gridtelemetry/streaming/snapshot.py)) stay public. Nothing is committed back to the repository. [`docs/snapshot/run.json`](docs/snapshot/run.json) is an example run made locally.

```bash
docker compose --profile spark run --rm --no-deps -e POSTGRES_DSN= spark python -m gridtelemetry.streaming.snapshot
python scripts/build_site.py      # -> _site/index.html (add --run path/to/run.json for another run)
```

## On AWS

The same pipeline writes its Iceberg tables to **Amazon S3**, registered in the **AWS Glue Data Catalog**, and **Amazon Athena** reads them back. The [AWS workflow](.github/workflows/aws.yml) does it end to end and leaves nothing behind:

1. `terraform apply` creates the lake: an S3 bucket, a Glue database and an Athena workgroup ([`infra/aws`](infra/aws/main.tf)).
2. Simulator → Kafka → Spark Structured Streaming, with `ICEBERG_CATALOG=glue`: the tables are written to S3 and registered in Glue.
3. Compaction: Iceberg's `rewrite_data_files` merges the small files each micro-batch leaves, then `expire_snapshots` ([`maintenance.py`](src/gridtelemetry/streaming/maintenance.py)).
4. Athena, a different engine, counts the rows and checks them against the pipeline's numbers ([`athena_check.py`](scripts/athena_check.py)).
5. `terraform destroy`, even when a step fails, then a check that the bucket, database and workgroup are gone.

**A real run** ([AWS #2](https://github.com/ferserna95/grid-telemetry-streaming/actions/runs/49318519974), 30 simulated minutes, 14 Dec 2026). Athena, reading the Iceberg tables from S3 through Glue, matched the pipeline on every count:

| Check | Athena | Pipeline |
|---|---:|---:|
| readings in `telemetry_raw` | 18,000 | 18,000 |
| alerts | 25 | 25 |
| injected events in `ground_truth` | 6 | 6 |
| substations in `telemetry_1min` | 10 | 10 |

Compaction took `telemetry_raw` and `telemetry_1min` from 16 files and 16 snapshots each to 1 and 1, and `alerts` from 10 to 1. Each Athena query scanned under 0.01 MB. `terraform destroy` removed the 6 resources and the last step confirmed nothing was left.

**What the first run caught.** Run #1 passed the pipeline and the Athena check, then `terraform destroy` was denied: Glue checks `DeleteDatabase` against the database's user-defined functions too, even when there are none, and the role did not allow that resource. The cleanup check flagged the bucket and database left behind. The role now covers it ([`bootstrap`](infra/aws/bootstrap/main.tf)), and run #2 cleaned everything up.

**Cost and safety.** A run costs a few cents: S3 and Athena for under an hour, Athena queries capped at 1 GB scanned. The bucket's objects expire after 3 days in case a run ever fails to clean up, and the last step fails the run if anything is left. GitHub authenticates with OIDC: no stored keys. The role it assumes can only touch this project's bucket, Glue database and Athena workgroup, and only from the `aws` environment, which needs the owner's approval for each run. The state bucket and that role are created by [`infra/aws/bootstrap`](infra/aws/bootstrap/main.tf), whose own state is kept in that bucket.

**Kinesis.** [`kinesis.py`](src/gridtelemetry/kinesis.py) publishes the same messages to Amazon Kinesis Data Streams (`--transport kinesis`), keyed by substation so each one stays ordered on its shard, in PutRecords batches with retries for throttled records. Kinesis is not available on the AWS Free plan this project runs on, so it is tested against [moto](https://github.com/getmoto/moto), an open-source AWS emulator, not against real Kinesis.

## Data and standards

Colombia only. Hourly demand comes from XM (the grid operator); frequency, voltage and loading limits come from CREG regulation (Código de Redes). Second-by-second substation measurements are not public in Colombia, so the telemetry is **simulated** on top of those real inputs, and every injected event is labelled so detection can be measured.

## License

MIT
