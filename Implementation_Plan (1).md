# Implementation Plan — StraitWatch

**Real-time and historical maritime traffic intelligence for the Strait of Gibraltar and Tanger Med**
*Lambda architecture · Delta Lake medallion · Spark · Airflow · MLflow · Superset · Grafana*

| | |
|---|---|
| Course project | *Processus Décisionnel BigData* — EMSI (cahier des charges, 2 pages) |
| Delivery date | **Sunday 13 December 2026** |
| Plan date | 15 November 2026 (28 days to delivery) |
| Team | One trinôme — Member A / B / C (roles in §10) |
| Tool versions checked | 15 November 2026 (§6.1) — re-check pinned tags at kickoff |
| Languages | This plan in English. Fiche de proposition, report and slides in French. |

## Contents

0. At a glance
1. Problem, value and decisions supported
2. Requirements traceability (brief → solution → evidence)
3. Topic selection and Plan B
4. Data sources and ingestion design
5. Architecture: Lambda + medallion
6. Technology stack, Compose layout and resources
7. Data model and naming conventions
8. Work packages and tasks (WP0 – WP10)
9. Repository structure
10. Team organisation
11. Timeline, gates and scope control
12. Testing, acceptance and SLOs
13. Risk register
14. Deliverables plan (repo, report, slides, demo, contribution sheet)
- Appendix A — Fiche de proposition (French, ready to submit)
- Appendix B — Config and code skeletons
- Appendix C — References

---

## 0. At a glance

### 0.1 What we build

StraitWatch ingests **live AIS vessel-tracking messages** for the Strait of Gibraltar and the approaches to Tanger Med, plus an **operational port-calls database captured by CDC**. Everything lands in a **Delta Lake** lakehouse (Bronze → Silver → Gold). Two paths run side by side:

- a **speed layer** (Spark Structured Streaming): live map, anomaly alerts and ETA predictions within seconds;
- a **batch layer** (Airflow + Spark): exact hourly KPIs, an analytical cube, model training and data maintenance.

They are **reconciled in Gold** and exposed through **Superset** (business dashboards) and **Grafana** (real-time monitoring). Quality is enforced with **Great Expectations**, models are tracked in **MLflow**, governance is handled with **OpenMetadata**, RBAC and a GDPR pack (pseudonymisation, retention, erasure).

### 0.2 Why this project

- **Real, live, messy, high-volume events** (expected: millions of messages per day — to be measured in the spike) → distributed processing is justified, and Great Expectations has real defects to catch (AIS "not available" sentinel values, duplicates, out-of-order messages).
- **Both dimensions are natural**: a long accumulating history (batch) and a low-latency need (speed) → Lambda is a *justified* choice rather than a formality.
- **A measurable ML problem**: minutes until a vessel crosses a virtual gate in the Strait, with a physics baseline (distance ÷ speed) to beat → an honest evaluation story for the report.
- **Governance with substance**: identifiers of leisure/fishing craft can single out a natural person, and the port-ops database holds contact data → pseudonymisation, retention and erasure-through-CDC are demonstrable (GDPR as required by the brief; Moroccan Law 09-08 / CNDP as local context).
- **Distinct and regionally relevant**: maritime AIS is rarely picked for course projects (confirm at validation); the Strait and Tanger Med are strategic for Morocco.
- **Demo-friendly**: live ship map, alert feed, late-data experiment, lineage graph, an erasure request executed on stage.

### 0.3 Key decisions (details in §5 and §6)

| # | Decision | Why | Fallback |
|---|---|---|---|
| D1 | **Lambda**, with Bronze as the immutable, replayable log | Large history + low-latency need; Kappa would need long Kafka retention and expensive replays on a laptop | — |
| D2 | **Replay-first ingestion**: recorded real AIS can be replayed through NiFi at ×1–×60; the live feed is a parameter switch | The demo must not depend on Wi-Fi or on a beta third-party API | Replay only |
| D3 | **Lakehouse storage = shared Docker named volume** (`/lakehouse`), not an S3 store | POSIX gives Delta safe concurrent commits from several Spark applications; MinIO community edition was archived on 25 Apr 2026 (no official images) | Optional S3 profile (SeaweedFS or Garage) with a single-writer-per-table rule |
| D4 | **One Spark streaming application running several queries** | One JVM instead of five on a laptop | Split apps if RAM allows |
| D5 | **Business logic written once** (`straitwatch.transforms`) and used by both batch and streaming | The classic Lambda risk is duplicated logic | Parity tests (§12) |
| D6 | **Compose profiles + stack-by-stack demo** | All services (~14 GB) + OpenMetadata (≥ 6 GB) will not fit a 16 GB laptop at once | Stronger demo machine |
| D7 | **Every risky tool is time-boxed (1–2 days) with a pre-agreed fallback** | Only 28 days | §13 |

### 0.4 Do these in the next 48 hours

1. **Submit the one-page proposal** (Appendix A). The brief requires validation *before development starts*.
2. Create a free aisstream.io API key and run the 30–60 minute **feasibility spike** (T0.2). This is a measurement, not project code.
3. Check machine capacity (RAM, CPU, disk, WSL2 limits) and decide on the demo machine (§6.4).
4. Create the Git repository and the task board; agree roles (§10).
5. As soon as validation is confirmed, start the **AIS recorder** on an always-on machine (T0.4) so history accumulates while the platform is built.

### 0.5 How to use this plan

- **Humans**: read §0–§7 once, then work from §8 (tasks) and §11 (timeline).
- **Coding agents** (or anyone executing task by task): follow the executor rules below. Every task has an ID, an owner and a **Verify** check; a task is done only when its Verify passes.

**Executor rules**

1. Only the T0.x tasks are allowed before the instructor validates the subject.
2. Work in task order inside a work package; do not continue past a failing **Verify**.
3. Pin exact versions from §6.1. Never use `latest` tags, Bitnami images or MinIO community images.
4. Business logic lives only in `src/straitwatch/transforms/`; streaming and batch jobs import it (D5).
5. No secrets in Git. Use `.env` (see `.env.example`) and Docker secrets.
6. Jobs must be **idempotent**: MERGE on natural keys, Delta `txnAppId`/`txnVersion` for appends, re-runnable DAG tasks.
7. Run `make test` before every commit. Update `docs/` in the same PR as the code (the report is written from `docs/`).
8. Never rely on `--packages` at demo time: jars are baked into the Spark image (§6.3).
9. If blocked for more than 2 hours, apply the fallback in §13 and record an ADR in `docs/decisions/ADR-NNN.md`.
10. Spark 4 runs with **ANSI mode ON by default** (verified on 4.1.3). On dirty data use the `try_*` variants (`try_cast`, `try_to_timestamp`, `try_element_at`), which return NULL instead of raising. Confirmed locally: `arr[0]` on an empty array and `to_timestamp('')` both raise.

---

## 1. Problem, value and decisions supported

### 1.1 Context

The Strait of Gibraltar is one of the world's busiest maritime chokepoints, and Tanger Med is a major transshipment hub on its southern shore. Port authorities, traffic-monitoring centres and shipping agents need (a) a live picture of who is where, (b) reliable arrival estimates, and (c) early warning on abnormal behaviour — and they need the same facts, reconciled, in historical analytics for planning.

### 1.2 Stakeholders and the decisions they take

| Stakeholder | Decision | Indicators | Latency need |
|---|---|---|---|
| Port authority / pilotage planners | Schedule pilots and tugs, plan berth windows | ETA at gate, vessels inbound in the next 3 h, ETA error | seconds–minutes (speed layer) |
| Traffic-monitoring / safety watch | Which vessels to call or follow up | Anomaly events (AIS silence, position jump, loitering) | seconds–minutes |
| Traffic analysts / management | Capacity and seasonality planning | Hourly/daily transits by type, direction and zone (cube), congestion index | hourly/daily (batch layer) |
| Data protection officer | Prove GDPR compliance | Erasure SLA, retention runs, access matrix, PII inventory | daily |
| Data / ML team | Keep the platform trustworthy | DQ pass rate, latency, drift, reconciliation delta | continuous |

### 1.3 Analytical and predictive questions

- **A1** How many vessels cross the Strait per hour and per day, by ship type and direction?
- **A2** When and where does congestion build up near Tanger Med?
- **A3** How good is the feed itself (coverage holes, duplicates, late messages) and does it vary by hour?
- **P1 (core ML)** *How many minutes until a vessel crosses Gate G1?* — regression with Spark MLlib, compared against the physics baseline `distance ÷ closing speed`.
- **P2 (stretch)** Which vessels behave unusually compared with their peers? — KMeans distance score on kinematic features.

### 1.4 KPI catalogue (thresholds are provisional until measured)

| KPI | Definition | Layer | Refresh |
|---|---|---|---|
| Active vessels | Distinct `vessel_token` with a valid position in the last 10 min | speed | 10 s |
| Message rate and valid rate | Messages per second; share passing the blocking GX suite | speed | 10 s |
| Hourly transits (EB/WB) | Vessels crossing Gate G1 per hour and direction | batch (+ speed approximation) | hourly |
| Congestion index | Vessels with SOG < 1 kn in the Tanger Med approach/anchorage zone ÷ p90 baseline of the same hour-of-week | speed + batch | 1 min / hourly |
| ETA at gate (min) | Model prediction for vessels with closing speed > 1 kn and distance ≤ 40 NM | speed (model trained in batch) | 10 s |
| ETA error | Absolute error in minutes by distance band and ship type | batch | daily |
| Anomaly events | `AIS_SILENCE` (≥ 15 min without messages after SOG > 3 kn), `POSITION_JUMP` (implied speed > 60 kn), `LOITERING` (SOG < 1 kn outside port/anchorage > 60 min) | speed + batch | 1 min / hourly |
| Reconciliation delta | Relative difference speed vs batch for messages and distinct vessels | batch | hourly |
| DQ pass rate | % rows passing the blocking suite; quarantine count by reason | stream + batch | per batch |
| Pipeline latency | p50/p95 of `event_ts → Gold_rt commit` | speed | 1 min |
| Declared-vs-predicted ETA gap (P1) | CDC `port_calls.declared_eta` against the model prediction | batch | hourly |

---

## 2. Requirements traceability (brief → solution → evidence)

| Brief requirement (cahier des charges) | How StraitWatch satisfies it | Evidence |
|---|---|---|
| Ingestion with Kafka Connect, Debezium or NiFi | NiFi (WebSocket live feed and file replay) → Kafka; Debezium on Kafka Connect for PostgreSQL CDC | `infra/nifi/`, `infra/connect/`; demo scene 2 |
| At least one source in stream or CDC | AIS live stream **and** Postgres CDC | §4 |
| Lakehouse in Delta Lake (or Iceberg) | Delta Lake 4.3 on a shared volume; Bronze/Silver/Gold | §5.3, §7 |
| Quality control with Great Expectations | GX Core suites at the Silver entry, quarantine table, Data Docs, results table | WP4; demo scene 3 |
| Analytics: Spark SQL cube | `GROUP BY CUBE` / grouping sets → `gold.cube_traffic`, served by the Spark Thrift Server | WP5 (T5.3) |
| ML: ≥ 1 MLlib model with feature engineering | `GBTRegressor` for ETA-to-gate; trajectory, static-data and weather features; time-based evaluation | WP6 |
| MLOps: orchestrate the whole chain in an Airflow DAG with MLflow tracking | Master DAG `straitwatch_pipeline` (+ ML and governance DAGs); MLflow experiments and registry (alias `champion`) | WP7 |
| Restitution: business dashboard + real-time monitoring | 4 Superset dashboards; 2 Grafana dashboards (live ops, platform health) | WP8 |
| Governance: metadata catalogue, security, GDPR | OpenMetadata (tags, glossary, lineage), RBAC + secrets + network segmentation, pseudonymisation, retention, erasure, ROPA, DPIA-lite | WP9 |
| Lambda or Kappa, justified, with limits | Lambda; justification and limits in §5.2 | report §4 |
| Medallion semantics | Bronze = raw + ingest timestamp + source; Silver = cleaned/deduplicated/typed with GX at entry; Gold = cube, features, KPIs | §5.3 |
| Lambda: both paths and their reconciliation in Gold | Speed tables + batch tables + unified view + audit table; late-data experiment | §5.4; demo scene 4 |
| Real or realistic data, volume that justifies distributed processing | Live AIS + recorded history (millions of messages per day expected) | §4.3 |
| Batch and real-time dimensions | Hourly/daily batch and 10-second streaming | §5 |
| Feasible with Docker Compose locally | Profiles, resource caps, stack-by-stack demo | §6 |
| Subject distinct from other groups | Maritime AIS — to confirm at validation | §3 |
| Deliverables 1–5 (repo, report, slides, live demo, contribution sheet) | §14 | §14 |

---

## 3. Topic selection and Plan B

### 3.1 Why maritime AIS (assessment against the validation criteria)

Legend: ✔ strong · ◐ partial · ✖ weak. Replay = a recorded dataset pushed through Kafka (acceptable by the brief, but less convincing than a live source).

| Candidate | Real data and volume | Live source (not only replay) | Batch history | MLlib case | Local feasibility | Likely distinct | GDPR angle | Decision value |
|---|---|---|---|---|---|---|---|---|
| **Maritime AIS — Strait of Gibraltar (chosen)** | ✔ | ✔ | ◐ (self-recorded, optional public archives) | ✔ | ◐ | ✔ | ◐ | ✔ |
| Network security lakehouse (labelled flow datasets such as CIC-IDS) | ◐ (lab-generated) | ✖ (replay) | ✔ | ✔ | ✔ | ◐ | ✔ (IP addresses) | ✔ |
| Smart-meter energy forecasting | ✔ | ✖ (replay) | ✔ | ✔ | ✔ | ◐ | ✔ | ✔ |
| Urban bike-share (GBFS live + trip history) | ✔ | ✔ | ✔ | ✔ | ✔ | ✖ (popular) | ◐ | ✔ |
| E-commerce clickstream | ✔ | ✖ (replay) | ✔ | ✔ | ✔ | ✖ (very popular) | ✔ | ◐ |

**Decisive factors for AIS**: a genuinely live external source, regional relevance, rare topic, dirty data that makes Great Expectations meaningful, and an unambiguous Lambda story. **Honest weaknesses**: history must be self-recorded (cold start), the live API is a beta service without guarantees, and geometry adds domain complexity. The mitigations are D2 (replay-first), the Go/No-Go spike (T0.2) and Plan B below.

### 3.2 Go/No-Go rule for the live feed (T0.2)

Run a 30–60 minute listener on the AOI bounding box (initial values in `config/aoi.yaml`, to be tuned on a map). **GO** if the feed sustains **≥ 10 messages/s on average** and shows **≥ 150 distinct MMSI** in 30 minutes. Otherwise widen the AOI or switch to a busier region with the same pipeline (only `aoi.yaml` changes). If the API is unavailable, continue with replay only and document the limit.

### 3.3 Plan B (if the subject is refused, duplicated, or the spike fails badly)

The architecture, stack, governance pack, DAG structure and timeline stay valid; only parsers, Gold features and the ML target change.

| Plan B | Stream / CDC | Batch | ML target | GDPR angle |
|---|---|---|---|---|
| **B1 — Network security lakehouse** | Labelled flow records replayed through NiFi; CDC on an asset-inventory DB | Full labelled dataset (multi-million flows) | Attack classification (RandomForest/GBT, macro-F1, per-attack recall, time-based split) | IP addresses are personal data → pseudonymisation, truncation in dashboards |
| **B2 — Smart-meter energy** | Half-hourly readings replayed; CDC on customer/tariff DB | Multi-year household readings | Next-day load forecast per customer group | Household consumption is personal data → aggregation thresholds |
| **B3 — Urban bike-share** | Live station-status feed; CDC on maintenance tickets | Historical trips | Station availability next 30 min | Member data in CDC → pseudonymisation |

Ask the instructor which of these (if any) is already taken, as the brief forbids duplicates without prior agreement.

---

## 4. Data sources and ingestion design

### 4.1 Source inventory

| ID | Source | Type | Access | Ingestion tool | Kafka topic / landing | Volume (measure in the spike) | Personal data |
|---|---|---|---|---|---|---|---|
| S1 | **AIS live** — aisstream.io | Stream | Secure WebSocket (JSON). Free API key. One subscription message (key + bounding boxes + optional message-type filter) must be sent within 3 s of connecting. WebSocket only, no REST. | NiFi `ConnectWebSocket` → `PublishKafka` | `ais.raw` (key = MMSI) | Estimate 10–60 msg/s → 0.9–5 M messages/day | Pseudonymous vessel identifiers |
| S1b | **AIS replay** — our own recordings (NDJSON.gz) | Stream (replayed) | Files in `data/recordings/` | NiFi `ListFile/FetchFile → CompressContent → SplitText → ControlRate → PublishKafka` | `ais.raw` (attribute `source=replay`) | Same as S1; speed factor ×1–×60 | Same |
| S2 | **Port-ops OLTP** — PostgreSQL `portops` (simulated, seeded with real vessels seen in AIS) | **CDC** | Debezium PostgreSQL connector (`pgoutput`, logical replication) | Kafka Connect (Debezium) | `portops.public.port_calls`, `portops.public.vessel_registry`, `portops.public.erasure_requests` | ~10–100 changes/min | **Yes** — agent/master contact details (Faker-generated) |
| S3 | **Marine weather** — Open-Meteo Marine API (P1 enrichment) | Hourly poll (micro-batch) + historical pull | HTTPS JSON, free for non-commercial use, no key, CC BY 4.0 attribution required | NiFi `InvokeHTTP` → Kafka (live); Airflow task → landing files (history) | `weather.marine.raw` | Tiny | No |
| S4 | **Reference files** — World Port Index, MMSI MID → flag table, AOI/zone/gate definitions | Batch | CSV/YAML in repo or downloaded once | Spark batch loader (landing → Bronze) | `/lakehouse/landing/reference/` | Small | No |

> If NiFi's WebSocket flow cannot be stabilised within its time-box (T2.1, 1 day), the fallback is a ~40-line Python gateway (`websockets` → Kafka producer) packaged as a container. Record this as an ADR and keep NiFi for the replay, weather and file flows so the brief's ingestion requirement remains covered together with Debezium.

### 4.2 AIS message handling rules

Subscribe only to the message types we use: `PositionReport`, `StandardClassBPositionReport`, `ExtendedClassBPositionReport`, `ShipStaticData`, `StaticDataReport`. Verify field names against aisstream's published message models before writing schemas.

| Rule | Detail |
|---|---|
| "Not available" sentinels → `NULL` | SOG `102.3` kn, COG `360`, true heading `511`, latitude `91`, longitude `181`, rate of turn `-128`, navigational status `15` (undefined). *Verified on PySpark 4.1.3: sentinel → NULL logic works.* |
| MMSI validity | 9 digits, first digit 2–7 (MID range) — others are quarantined |
| Timestamps | `MetaData.time_utc` is a *string*; parse explicitly with `try_to_timestamp` after trimming fractional digits and the trailing zone text (plain `to_timestamp` raises on bad input under ANSI), always store UTC |
| Duplicates | The same message may arrive via several receivers → deterministic `msg_id = sha256(mmsi, event_ts, lat, lon, msg_type)` |
| Ordering | No guarantee; event time ≠ arrival time → watermarks in streaming, late-data fix in batch |
| Static data | `ShipStaticData`/`StaticDataReport` carry type, dimensions, draught, destination, ETA → `silver.ais_static` (latest per vessel + history) |

### 4.3 Volume model and history plan

Illustrative at 30 msg/s (replace with spike measurements):

| Item | Estimate |
|---|---|
| Messages per day / per 14 days | ≈ 2.6 M / ≈ 36 M |
| Raw JSON per message | ≈ 0.4–0.6 KB → ≈ 15–20 GB raw over 14 days |
| Bronze Parquet (Delta), compressed | ≈ 2–4 GB over 14 days |
| Silver + Gold | ≈ 50–70 % of Bronze |

**History strategy**: the recorder (T0.4) writes hourly NDJSON.gz files on an always-on machine from the day validation is confirmed. By 1 December we expect ≥ 14 days. Gaps are acceptable and are reported as coverage in the report. **Cold-start mitigation**: if the history is thin when ML work starts (T6.3), train on whatever is available and state it; if the live feed was unusable, use the Plan B dataset (§3.3) for the ML part only.

The repository ships the **recorder script, a 1-hour sample (≤ 10 MB) and the generators**, not the full recordings (deliverable 1: "jeu de données ou script de génération"). Check the aisstream terms before sharing recorded data outside the team.

### 4.4 Kafka topics

| Topic | Partitions | Retention | Key | Notes |
|---|---|---|---|---|
| `ais.raw` | 3 | 7 days | MMSI (ordering per vessel) | `lz4` compression |
| `ais.dlq` | 1 | 14 days | — | Non-JSON or oversized payloads from NiFi |
| `weather.marine.raw` | 1 | 7 days | grid-point id | P1 |
| `portops.public.port_calls` | 1 | 7 days | primary key | Debezium envelope (`before/after/op/ts_ms/source`) |
| `portops.public.vessel_registry` | 1 | 7 days | primary key | Same |
| `portops.public.erasure_requests` | 1 | 7 days | primary key | Same |
| `connect_configs`, `connect_offsets`, `connect_statuses` | — | compacted | — | Kafka Connect internal |

### 4.5 Ingestion flows

**NiFi (2.x, HTTPS only; Java 21 image)**

| Flow | Processors (outline) | Notes |
|---|---|---|
| `ais_live` | `ConnectWebSocket` (client service → `wss://stream.aisstream.io/v0/stream`) → on *connected*: `ReplaceText` (builds the subscription JSON from parameters; API key is a *sensitive parameter*) → `PutWebSocket` (same session id) ; on *text message*: `EvaluateJsonPath` (`$.MetaData.MMSI` → attribute) → `PublishKafka` (key `${mmsi}`) ; failures → `ais.dlq` | Subscription must go out within 3 s of connecting; add reconnect with back-off |
| `ais_replay` | `ListFile` → `FetchFile` → `CompressContent` → `SplitText` (1 line) → `ControlRate` (messages/s × speed factor) → `PublishKafka` | Speed factor and file glob are parameters; add `source=replay` |
| `weather_poll` (P1) | `InvokeHTTP` (scheduled hourly) → `SplitJson` → `PublishKafka` | Display "Weather data by Open-Meteo.com" wherever weather is shown |

Export every flow definition to `infra/nifi/flows/` and parameter contexts to `infra/nifi/parameters/` (no secrets). NiFi data provenance is a free lineage and audit artefact for the demo.

**Debezium (Kafka Connect)**

- PostgreSQL started with `wal_level=logical`; a publication limited to the three tables; a dedicated replication user.
- Connector key settings: `plugin.name=pgoutput`, `topic.prefix=portops`, `table.include.list=public.port_calls,public.vessel_registry,public.erasure_requests`, `snapshot.mode=initial`, `tombstones.on.delete=true`, JSON converters with schemas disabled (keep the *envelope* in Bronze; unwrap in Silver). Skeleton in Appendix B (B8).
- Debezium images come from the Debezium project registry; pin an exact `3.x.Final` tag and verify it exists before relying on it.

### 4.6 Port-ops simulator (S2)

`simulators/portops_sim.py` creates and mutates the OLTP data so CDC has real `c/u/d` events:

- **`vessel_registry`**: seeded from vessels observed in `ShipStaticData` (MMSI, IMO, name, flag, type) plus owner/agent contact fields generated with Faker (the PII).
- **`port_calls`**: one row per vessel heading to Tanger Med (detected from the AIS *destination* text, with a manual allow-list as a fallback), with `declared_eta`, `berth`, `status` (`EXPECTED → ARRIVED → BERTHED → DEPARTED`), corrections of ETA (updates) and cancellations (deletes).
- **`erasure_requests`**: rows inserted on demand (subject token, requested_at, status) to drive the GDPR demo.
- Deterministic seed and a `--rate` option so tests and demos are reproducible.

---

## 5. Architecture: Lambda + medallion

### 5.1 Diagram

```mermaid
flowchart LR
  subgraph SRC["Sources"]
    AIS["AIS live<br/>aisstream WebSocket"]
    REP["AIS replay<br/>recorded NDJSON"]
    OPS[("PostgreSQL port_ops<br/>simulated OLTP")]
    WX["Marine weather API<br/>Open-Meteo"]
    REF["Reference files<br/>ports, MID, zones"]
  end

  subgraph ING["Ingestion"]
    NIFI["Apache NiFi"]
    DBZ["Debezium<br/>on Kafka Connect"]
  end

  KAFKA[["Kafka KRaft<br/>ais.raw / portops.* / weather.*"]]

  subgraph SPD["Speed layer: Spark Structured Streaming (1 app, N queries)"]
    S1["bronze_ais / bronze_cdc"]
    S2["silver_ais / silver_cdc"]
    S3["gold_rt + scoring"]
  end

  subgraph LH["Lakehouse: Delta Lake on shared volume"]
    BR["Bronze<br/>raw + ingest_ts + source"]
    SI["Silver<br/>typed, deduplicated<br/>GX gate + quarantine"]
    subgraph GO["Gold"]
      GRT["Speed views<br/>minute, hour, last position"]
      GBA["Batch views<br/>hourly KPIs, cube, features"]
      GUN["Unified view<br/>+ reconciliation audit"]
    end
  end

  subgraph BAT["Batch layer: Airflow + Spark"]
    B1["Silver compaction<br/>+ late-data fix"]
    B2["Gold batch + cube"]
    B3["Reconcile<br/>advance watermark"]
    B4["ML train, evaluate, promote"]
  end

  AIS --> NIFI
  REP --> NIFI
  WX --> NIFI
  OPS --> DBZ
  NIFI --> KAFKA
  DBZ --> KAFKA
  REF --> B1
  KAFKA --> S1 --> BR
  BR --> S2 --> SI
  SI --> S3 --> GRT
  SI --> B1 --> B2 --> GBA
  GRT --> B3
  GBA --> B3 --> GUN
  SI --> B4
  B4 --> MLF["MLflow registry<br/>alias champion"]
  MLF --> S3

  GUN --> STS["Spark Thrift Server"] --> SUP["Superset<br/>business dashboards"]
  GRT --> PGS[("PostgreSQL serving<br/>rt, ops, vault")] --> GRA["Grafana<br/>real-time monitoring"]
  AF["Airflow master DAG"] -. orchestrates .-> BAT
  AF -. health checks .-> SPD
  OM["OpenMetadata<br/>catalogue, lineage, tags"] -. metadata .-> LH
  GX["Great Expectations<br/>suites + Data Docs"] -. validates .-> SI
```

Export the diagram to PNG/SVG for the report with `mmdc` (mermaid-cli) and store it in `docs/assets/`.

### 5.2 Why Lambda, why not Kappa, and the limits

**Why Lambda**

1. **Large accumulating history + low-latency need.** Millions of messages per day; features, the model and the cube need exact full-history recomputation, while operators need updates within seconds.
2. **Different contracts for the two paths.** The speed layer is approximate and bounded by watermarks (late data dropped from real-time windows; `approx_count_distinct`). The batch layer is exact, complete and repeatable.
3. **ML is naturally split**: training in batch, scoring in streaming with the model loaded from the MLflow registry.
4. The brief requires both dimensions and their reconciliation in Gold.

**Why not Kappa as the primary design.** Replaying weeks of AIS from Kafka on a laptop needs long retention and long replay times, and ML training and cube builds are batch-shaped. We still obtain Kappa-style **reprocessing inside the lakehouse**: Silver streams from Bronze (a Delta table), so a logic change is applied by resetting the Silver checkpoint and replaying Bronze (§5.5).

**Limits to state in the report, and how we mitigate them**

| Limit | Consequence | Mitigation |
|---|---|---|
| Two paths to operate | More moving parts, double compute | One transform library (D5), one master DAG, heartbeat health checks |
| Reconciliation lag | The serving view shows speed-layer (approximate) values for the most recent ≈ 3 h | `source` column in the unified view, thresholds, audit table |
| HLL vs exact distinct counts | Small systematic delta on `vessels` (exact distinct is rejected in streaming aggregations — confirmed on Spark 4.1.3) | Document expected error; tune `rsd`; compare with batch |
| Late data beyond the watermark | Speed layer undercounts | Batch recomputation; late-arrival metric |
| Small files from streaming writes | Read amplification | `OPTIMIZE` + auto-compaction, longer triggers for Silver/Gold |
| Concurrent writers on the same table | Commit conflicts | Ownership rule: streaming owns the last 3 h of Silver, batch owns older partitions; retry on conflict |
| Training/serving skew | Different features offline and online | Shared `features.py`; MVP features are single-message + static joins (no streaming state) |
| Single node | Not a real cluster | Architecture is cluster-ready (standalone Spark master/worker); document scaling assumptions |

### 5.3 Medallion layers

| Layer | Content | Main tables | Written by | Quality contract | Retention (policy) |
|---|---|---|---|---|---|
| **Bronze** | Raw as received, lossless, append-only. Technical columns: `source`, Kafka topic/partition/offset/timestamp, `ingest_ts`, `ingest_date`, `mmsi_token` (technical key used for erasure) | `bronze.ais_raw`, `bronze.portops_cdc_*`, `bronze.weather_marine_raw` | `bronze_*` streaming queries; reference loader | Row count equals Kafka offsets consumed (reconciliation check) | 30 days |
| **Silver** | Parsed, typed, deduplicated, conformed; GX checks at entry; invalid rows go to quarantine; vessel identifiers pseudonymised | `silver.ais_position`, `silver.ais_static`, `silver.ais_quarantine`, `silver.port_calls`, `silver.vessel_registry`, `silver.erasure_requests`, `silver.weather_marine_hourly` | `silver_*` streaming queries; batch compaction | GX suites (blocking + warning) | 12 months |
| **Gold** | Business-oriented aggregates and ML assets consumed by SQL, ML and dashboards | Speed: `traffic_minute_rt`, `traffic_hourly_rt`, `vessel_last_position`. Batch: `traffic_hourly_batch`, `cube_traffic`, `eta_training_set`. Shared: `anomaly_events`, `eta_predictions`, `ml_eval`, `reconciliation_audit`, `batch_state`, `dq_results` | Speed and batch layers | Non-negative counts, complete hourly buckets, reconciliation thresholds | 24 months |

### 5.4 Reconciliation protocol (Lambda serving layer)

1. **Boundary**: `batch_state.batch_watermark` = end of the last *finalised* hour. Hour *H* is finalised when `now ≥ H + 1 h + LATENESS_ALLOWANCE` (default 2 h → the streaming path "owns" roughly the last 3 h).
2. **Batch layer (hourly, Airflow)**: recompute exact KPIs for hours between the previous and the new watermark from Silver → `gold.traffic_hourly_batch` (MERGE on hour, zone, type).
3. **Reconcile**: compare `traffic_hourly_rt` with `traffic_hourly_batch` for the same hours on `msgs` and on `vessels` (HLL vs exact) → rows in `gold.reconciliation_audit` with `OK / WARN / FAIL` (thresholds in `config/thresholds.yaml`; start with msgs 1 % / 3 %, vessels 3 % / 6 % and calibrate).
4. **Advance** the watermark only if there is no `FAIL`; otherwise keep it and raise an alert (Grafana + DAG failure).
5. **Serve** through `gold.v_traffic_unified`: batch rows below the watermark, speed rows above it, with a `source` column (SQL in Appendix B, B5).
6. **Demo experiment**: inject 5–10 % of messages delayed 10–45 minutes (`tools/inject_late_data.py`) → the speed layer undercounts → batch run corrects → delta returns to ≈ 0, visible in Grafana.

### 5.5 Reprocessing without Kafka retention (Kappa-style inside the lakehouse)

- Silver reads Bronze as a Delta stream (`skipChangeCommits=true` so `OPTIMIZE` and GDPR deletes do not break the stream).
- To apply a logic change: stop the `silver_ais` query, version the transform, delete its checkpoint (and, if needed, the affected Silver partitions), restart → Bronze is replayed. Keep this as an ADR and as a demo/talking point.

### 5.6 Streaming queries (one Spark application, several queries)

| Query | Source → sink | Trigger | State / watermark | Idempotency |
|---|---|---|---|---|
| `bronze_ais` | Kafka `ais.raw` → `bronze.ais_raw` (append) | 5 s | none | Delta checkpoint |
| `bronze_cdc` | Kafka `portops.*` → `bronze.portops_cdc_*` | 5 s | none | Delta checkpoint |
| `silver_ais` | `bronze.ais_raw` → `silver.ais_position`, `silver.ais_static`, `silver.ais_quarantine` | 10 s | in-batch dedupe + insert-only MERGE on `msg_id` | MERGE |
| `silver_cdc` | `bronze.portops_cdc_*` → `silver.port_calls`, `silver.vessel_registry`, `silver.erasure_requests` | 10 s | latest-per-key inside the batch; MERGE by `op` and `ts_ms` | MERGE |
| `gold_rt_minute` | `silver.ais_position` → `gold.traffic_minute_rt`, `gold.vessel_last_position`, Postgres `rt.*` | 10 s | watermark 2 min; `foreachBatch` MERGE (update semantics) | MERGE |
| `gold_rt_hourly` | `silver.ais_position` → `gold.traffic_hourly_rt` | 30 s | watermark 10 min | MERGE |
| `anomaly_scan` | `gold.vessel_last_position` (timer thread, not a stream) → `gold.anomaly_events` | 60 s | — | MERGE |
| `scoring` (P1) | `silver.ais_position` + static (broadcast) → `gold.eta_predictions`, `rt.vessel_last_position` | 10 s | model alias polled every 60 s, hot-reload | append + `txnAppId` |

Latency budget (target, to be measured): source → Kafka ≈ 1 s, Bronze ≈ 5 s, Silver ≈ 10 s, Gold_rt ≈ 10 s, Grafana refresh 5 s → **p95 ≤ 45 s** end to end.

---

## 6. Technology stack, Compose layout and resources

### 6.1 Baseline versions (checked 15 November 2026)

Pin exact tags in `.env` and `infra/*/Dockerfile`. If a tag below does not exist when you pull it, take the nearest patch of the same line and record it in an ADR.

| Component | Baseline | Notes from the checks |
|---|---|---|
| Java / Python | Java 17 or 21 / Python 3.11–3.12 | Delta 4.x needs Java 17+; NiFi 2 images run Java 21 |
| **Apache Spark** | **4.1.3** (Scala 2.13) | 4.1.3 was the latest 4.1.x seen (July 2026). Spark 4.2.0 is out (July 2026) but is not used as baseline. **ANSI mode is ON by default** (verified locally on 4.1.3). Use the **same Spark version** in the cluster, the streaming container and the Airflow image |
| **Delta Lake** | **4.3.1** — `io.delta:delta-spark_4.1_2.13:4.3.1`; Python `delta-spark==4.3.1` | From Delta 4.1 on, Maven artifacts carry a Spark suffix (`_4.1_`). Always use the suffixed artifact that matches your Spark line; Delta 4.4.x also supports Spark 4.0/4.1/4.2 if you prefer it |
| **Kafka** | **4.3.x**, official `apache/kafka` image, single node, KRaft (no ZooKeeper) | 4.3.0 released 22 May 2026 |
| **Debezium** | **3.7.x** (GA September 2026) or 3.6.x; PostgreSQL connector with `pgoutput` | Connectors need Java 17+. Image from the Debezium registry; pin an exact `.Final` tag |
| **Apache NiFi** | **2.x** (≥ 2.7, pin the latest 2.x tag) | HTTPS only; `ConnectWebSocket`, `PublishKafka`, `InvokeHTTP` available |
| **PostgreSQL** | 16 (two instances: `pg-ops` with logical replication, `pg-meta`) | Version range tested by Debezium; 17 only after checking its docs |
| **Great Expectations** | **GX Core ≥ 1.19** (Spark 4 support landed in 1.19). **1.25.0** was installed and tested here against Spark 4.1.3 on pandas and Spark DataFrames — pin one exact 1.x | Create the `SparkSession` yourself and pass DataFrames; GX's own session helpers are deprecated |
| **Airflow** | **3.3.x**; official compose file uses CeleryExecutor → switch to **LocalExecutor** | The 3.2 line had reached end of life by July 2026. Airflow 3 splits `api-server`, `scheduler`, `dag-processor` |
| **MLflow** | **3.17.x** (3.17.1 on 13 Oct 2026); PostgreSQL backend store; artifacts on a volume | `mlflow.spark` works with MLlib `PipelineModel`; registry aliases (`models:/name@alias`) |
| **Superset** | **6.1.x or 7.x** — pin the tag you validate; custom image adding `pyhive`, `thrift` and SASL dependencies | Spark SQL URI: `hive://hive@spark-thrift:10000/default`. Known pitfall: SASL errors → start the Thrift Server in NOSASL mode and set `auth: NOSASL` in engine params |
| **Grafana OSS** | latest stable (pin); dashboards and data sources provisioned as code | |
| **OpenMetadata** | **1.12.x** | Local Docker quick-start needs **≥ 6 GiB RAM and 4 vCPU** allocated to Docker. Runs on its own Compose project/network |
| **Open-Meteo Marine API** | free for non-commercial use, no key, CC BY 4.0 attribution | P1 enrichment; check historical depth before relying on it |
| Prometheus + kafka-exporter | latest stable (P1) | |
| Object storage | **none by default** — shared volume (D3) | MinIO community edition was archived on 25 Apr 2026 and no longer has official images; if you want S3 semantics later use SeaweedFS or Garage and keep one writer per table |
| `bitnami/*` images | **avoid** | Old tutorials reference them; the free catalogue was restructured in 2025 and many tags no longer pull. Use official images |

> Spark 4.2 adds native geospatial types. We do **not** depend on them: distance and bearing are plain trigonometric Column expressions (tested, Appendix B6), so the project works on any Spark 4.x.

### 6.2 Compose profiles, services and planning RAM caps

The numbers are planning estimates; measure with `docker stats` at gate G1 and adjust `mem_limit`.

| Profile | Services | RAM cap |
|---|---|---|
| `core` | `kafka` 1.0 GB · `connect` (Debezium) 1.0 GB · `pg-ops` 0.3 GB · `pg-meta` 0.5 GB · `nifi` 1.5 GB (heap 1 GB) · `spark-master` 0.3 GB · `spark-worker` (4 cores) 3.0 GB · `kafka-init` (one-shot) | ≈ 7.6 GB |
| `stream` | `spark-streaming` (driver of the single streaming app) 1.0 GB · `sims` (port-ops simulator, late-data injector) 0.2 GB · `grafana` 0.3 GB | ≈ 1.5 GB |
| `serve` | `spark-thrift` 0.8 GB · `superset` (+ redis) 1.3 GB | ≈ 2.1 GB |
| `orch` | `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor` 2.5 GB · `mlflow` 0.4 GB | ≈ 2.9 GB |
| `obs` (P1) | `prometheus` + `kafka-exporter` 0.4 GB · `data-docs` (nginx for GX Data Docs) 0.05 GB | ≈ 0.45 GB |
| `gov` (separate Compose project) | OpenMetadata server + OpenSearch + database + ingestion | ≥ 6 GB |
| **Total** | without `gov` ≈ **14.5 GB**; with `gov` ≈ **20.5 GB** | |

Spark layout: one standalone master and **one worker with 4 cores**. The streaming app requests `spark.cores.max=2` (two 1-core executors); batch jobs submitted by Airflow request `spark.cores.max=2`. This leaves the Thrift Server and ad-hoc jobs a little headroom while still showing a real master/worker/executor setup.

### 6.3 Spark image and configuration

- Base on the official `apache/spark` image of your Spark version (Python variant; verify the tag), add Python dependencies (`delta-spark`, `great-expectations`, `mlflow`, `psycopg2-binary`, `pandas`, `pyarrow`, `pyyaml`, `requests`), install the project package.
- **Bake the jars** (Delta, Kafka source with its dependencies, PostgreSQL JDBC) into the image. Easiest reliable route: run a warm-up `spark-submit --packages …` at *build* time with `spark.jars.ivy=/opt/ivy`, then use the same Ivy directory at runtime. Test by disconnecting the network and running a Kafka→Delta job. *Never depend on downloading packages at demo time.*
- `spark-defaults.conf` essentials:

```
spark.sql.extensions                         io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog              org.apache.spark.sql.delta.catalog.DeltaCatalog
spark.sql.session.timeZone                   UTC
spark.sql.shuffle.partitions                 8
spark.scheduler.mode                         FAIR
spark.sql.streaming.stateStore.providerClass org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
spark.ui.prometheus.enabled                  true
spark.jars.ivy                               /opt/ivy
# demo only (erasure demo): allows VACUUM RETAIN 0 HOURS — never enable in "production" settings
spark.databricks.delta.retentionDurationCheck.enabled  false
```

- Delta table properties on streaming tables: `delta.autoOptimize.optimizeWrite=true`, `delta.autoOptimize.autoCompact=true` (verify names for your Delta version), plus custom properties `owner`, `description`, `pii_level` that the catalogue ingestion reads.

### 6.4 Host capacity and the demo machine

- **Minimum**: 16 GB RAM, 4+ cores, 40 GB free disk (SSD). With 16 GB run `core` + `stream` plus **one** of `serve` / `orch` at a time. On Windows set `.wslconfig` (memory ≈ 12 GB, swap 4 GB) and keep all bind-mounted data **inside the WSL filesystem or in named volumes** (NTFS bind mounts are slow and unreliable for Delta).
- **Demo machine**: agree by 25 November. Preferably ≥ 32 GB RAM so everything except `gov` runs live. On a 16 GB machine use the **stack-by-stack demo**: **stack A** = `core` + `stream` (Grafana included, ≈ 9 GB, scenes 1–3) → **stack B** = A + `orch` (≈ 12 GB, scenes 4–6) → **stack C** = A + `serve` with `orch` stopped (≈ 11 GB, scene 7) → **stack D** = `gov` alone with metadata ingested beforehand (≈ 6 GB+, scene 8). `make stack-a|b|c|d` start and stop the right profiles; start the next stack's missing services in the background during the previous scene (60–120 s). Each transition is scripted and rehearsed.
- Always keep **replay mode** as the default for the demo; live mode is switched on only if the venue network is reliable.

### 6.5 Ports (host)

| Service | Port | Service | Port |
|---|---|---|---|
| Kafka (external listener) | 29092 | Superset | 8088 |
| Kafka UI (optional) | 8085 | Grafana | 3000 |
| Kafka Connect REST | 8083 | MLflow | 5000 |
| NiFi UI (HTTPS) | 8443 | Prometheus | 9090 |
| `pg-meta` / `pg-ops` | 5432 / 5433 | GX Data Docs | 8089 |
| Spark master UI / RPC | 8090 / 7077 | Airflow API server / UI | 8082 |
| Spark worker UI | 8091 | OpenMetadata | 8585 |
| Streaming app UI | 4040 | Spark Thrift Server (JDBC / UI) | 10000 / 4041 |

---

## 7. Data model and naming conventions

### 7.1 Conventions

- `snake_case`; all timestamps in **UTC** (`spark.sql.session.timeZone=UTC`); dashboards display `Africa/Casablanca`.
- Spark SQL databases `bronze`, `silver`, `gold`, registered in the Thrift Server catalogue with `CREATE TABLE … USING DELTA LOCATION` (DDL in `sql/ddl/`). Paths: `/lakehouse/<layer>/<table>`; checkpoints: `/lakehouse/_checkpoints/<query>`; recordings: `data/recordings/`.
- Identifiers: raw `mmsi` exists only in Bronze payloads and in the restricted vault; everywhere else the **`vessel_token`** (first 16 hex characters of SHA-256 over `pepper|mmsi`, pepper kept in a Docker secret) is used. The Bronze column `mmsi_token` uses the same formula, so **one token addresses every layer**. A keyed hash through a pandas UDF using `hmac` is a stronger alternative if time allows.
- Every table carries properties `owner`, `description`, `pii_level` (`none` / `pseudonymous` / `personal`), `layer`.
- Partitioning: `event_date` or `ingest_date` (daily). `OPTIMIZE … ZORDER BY (vessel_token, event_ts)` on Silver weekly.

### 7.2 Bronze

| Table | Columns | Notes |
|---|---|---|
| `bronze.ais_raw` | `payload STRING`, `source STRING` (`aisstream` / `replay`), `kafka_topic`, `kafka_partition INT`, `kafka_offset BIGINT`, `kafka_ts TIMESTAMP`, `ingest_ts TIMESTAMP`, `ingest_date DATE`, `mmsi_token STRING` | Lossless; `mmsi_token` is a technical key computed from the Kafka key so erasure can address Bronze without parsing JSON |
| `bronze.portops_cdc_<table>` | `payload STRING` (full Debezium envelope), Kafka metadata, `ingest_ts`, `ingest_date` | One table per CDC topic |
| `bronze.weather_marine_raw` (P1) | `payload`, `ingest_ts`, `ingest_date` | |

### 7.3 Silver

| Table | Key columns | Notes |
|---|---|---|
| `silver.ais_position` | `msg_id` (PK), `vessel_token`, `msg_type`, `event_ts`, `event_date`, `lat`, `lon`, `sog_kn`, `cog_deg`, `heading_deg`, `nav_status`, `rot`, `flag_mid` (first three MMSI digits), `zone_id`, `ship_type_group`, `ingest_ts`, `source` | Sentinels already turned to NULL; `lat`/`lon` always valid here. `ship_type_group` and `zone_id` are denormalised at ingest time (latest static data, `UNKNOWN` if not yet seen) |
| `silver.ais_static` | `vessel_token` (PK of the "latest" view), `imo`, `ship_type`, `ship_type_group`, `length_m`, `beam_m`, `draught_m`, `destination`, `declared_eta`, `valid_from`, `is_current` | History kept (SCD2-style); names and call signs live only in the vault |
| `silver.ais_quarantine` | `msg_id`, `bronze_ref` (topic/partition/offset), `mmsi_token`, `dq_reasons ARRAY<STRING>`, `quarantined_ts`, `payload` | Rejected rows with reasons; same retention as Bronze because it keeps the raw payload |
| `silver.port_calls` | `call_id` (PK), `vessel_token`, `declared_eta`, `berth`, `status`, `agent_ref` (pseudonymised), `updated_ts`, `source_ts_ms` | Current state from CDC (`MERGE` by `op`; `source_ts_ms` orders the changes) |
| `silver.vessel_registry` | `vessel_token` (PK), `imo`, `flag`, `ship_type`, `length_m`, `valid_from`, `valid_to`, `source_ts_ms` | Contact fields dropped or pseudonymised (data minimisation) |
| `silver.erasure_requests` | `request_id` (PK), `subject_token`, `requested_at`, `status`, `completed_at` | Drives the erasure DAG |
| `silver.weather_marine_hourly` (P1) | `grid_id`, `hour_ts`, `wave_height_m`, `wind_wave_height_m`, `swell_height_m`, … | |

### 7.4 Gold

| Table / view | Grain | Main columns |
|---|---|---|
| `gold.traffic_minute_rt` | minute × zone × ship type | `msgs`, `vessels_approx`, `avg_sog_kn`, `max_sog_kn`, `updated_at` |
| `gold.traffic_hourly_rt` | hour × zone × ship type | `msgs`, `vessels_approx`, `avg_sog_kn`, `updated_at` |
| `gold.vessel_last_position` | vessel | `vessel_token`, `ship_type_group`, `lat`, `lon`, `sog_kn`, `cog_deg`, `event_ts`, `eta_pred_min`, `anomaly_flag` |
| `gold.traffic_hourly_batch` | hour × zone × ship type | `msgs`, `vessels` (exact), `avg_sog_kn`, `transits_eb`, `transits_wb`, `batch_run_id`, `computed_at` |
| `gold.cube_traffic` | grouping sets | `day`, `hour_of_day`, `zone_id`, `ship_type_group`, `flag_mid`, `msgs`, `vessels`, `transits`, `anomalies`, `gid` (`grouping_id`) |
| `gold.eta_training_set` | position report | features + label `minutes_to_gate` + `split` |
| `gold.eta_predictions` | prediction | `vessel_token`, `event_ts`, `eta_pred_min`, `model_version`, `scored_at`, later `actual_min` |
| `gold.anomaly_events` | event | `event_id`, `detected_ts`, `vessel_token`, `type`, `severity`, `lat`, `lon`, `details` (JSON), `status` |
| `gold.ml_eval` | run × metric × slice | `run_id`, `model_version`, `metric`, `slice`, `value`, `eval_ts` |
| `gold.reconciliation_audit` | window × metric | `run_ts`, `window_start`, `window_end`, `metric`, `speed_value`, `batch_value`, `rel_diff`, `status` |
| `gold.batch_state` | layer | `layer`, `watermark_ts`, `updated_at` |
| `gold.dq_results` | validation run | `run_ts`, `suite`, `layer`, `table`, `checked_rows`, `failed_rows`, `success_pct`, `blocking_failed` |
| `gold.v_traffic_unified` (view) | hour × zone × type | `source` (`batch` / `speed`), measures from the two paths |

### 7.5 Serving database (PostgreSQL `serving` on `pg-meta`)

| Schema | Tables | Access |
|---|---|---|
| `rt` | `vessel_last_position` (upsert), `kpi_minute` (rolling 24 h), `anomaly_feed` | Grafana read-only role |
| `ops` | `pipeline_heartbeat`, `dq_results`, `reconciliation`, `latency_e2e` | Grafana + engineers |
| `vault` | `vessel_identity` (`vessel_token`, `mmsi`, `imo`, `name`, `callsign`, `first_seen`) | **DPO / restricted role only** |

### 7.6 Config files (`config/`)

```yaml
# aoi.yaml — INITIAL VALUES, tune on a map during T6.1 (placeholders marked)
aoi:
  bbox: {lat_min: 35.60, lon_min: -6.20, lat_max: 36.30, lon_max: -5.00}
gates:
  g1_meridian:            # virtual north-south line across the Strait
    lon: -5.60
    lat_min: 35.85
    lat_max: 36.12
zones:
  strait:               {type: bbox,   lat_min: 35.80, lon_min: -5.90, lat_max: 36.15, lon_max: -5.20}
  tanger_med_approach:  {type: circle, lat: 35.90, lon: -5.50, radius_nm: 8}   # PLACEHOLDER — set from a chart
```

`thresholds.yaml` (reconciliation, anomalies, DQ), `retention.yaml` (Bronze 30 d, Silver 12 months, Gold 24 months; **demo override** = minutes) and `rules` for GX suites live beside it. Keep every threshold in config, not in code.

---

## 8. Work packages and tasks (WP0 – WP10)

**Owners** follow the brief's three roles: **A** = ingestion, lakehouse and quality · **B** = analytics and ML · **C** = orchestration, visualisation and governance. Each major component also has a **backup owner** (§10).
**Priority**: **P0** must ship · **P1** should ship if on schedule · **P2** only if time remains. Tasks without a tag are P0.
**Definition of done (any task)**: merged by pull request with one approval · tests added · config in `config/` · docs updated in `docs/` · its **Verify** check passes · no secret committed.
Code skeletons referenced as **B1–B11** are in Appendix B (with their test status in B0).

### WP0 — Validation and kickoff (15–18 Nov)

Goal: get the subject validated, measure the live feed, prepare the workspace. *Only these tasks are allowed before validation.*

| ID | Owner | Task | Verify |
|---|---|---|---|
| T0.1 | A+B+C | Submit the one-page proposal (Appendix A). Ask about duplicate subjects and about the live-feed risk. Store the written answer in `docs/validation/`. | Written confirmation stored; README shows status "validated" |
| T0.2 | A | **Feasibility spike (measurement only)**: create the aisstream key, listen 30–60 min on the AOI bbox, log messages/s by type, distinct MMSI, receive delay; plot positions on a map. | `docs/spike_ais.md` filled; Go/No-Go decided with the rule in §3.2 |
| T0.3 | C | Capacity check: RAM/CPU/disk, WSL2 and Docker limits; shortlist the demo machine. | `docs/environment.md`; `docker info` shows the planned memory |
| T0.4 | A | **AIS recorder** on an always-on machine: hourly `NDJSON.gz` files in `data/recordings/` (`tools/record_ais.py`, restart-on-failure, coverage report). Start only after validation. | After 24 h: ≥ 20 hourly files with plausible sizes |
| T0.5 | C | Repository, branch protection, PR template, task board with the T-IDs, `docs/decisions/` seeded, README skeleton. | Repo link shared; every task has an issue |

### WP1 — Platform foundation (19–23 Nov)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T1.1 | C | Repository scaffold per §9: `Makefile`, `.env.example`, ruff + pytest config, pre-commit, CI skeleton (lint + unit tests). | `make lint test` passes on a clean clone |
| T1.2 | A | Compose `core` profile: Kafka (KRaft), `pg-ops` (`wal_level=logical`), `pg-meta`, Kafka Connect (Debezium), Spark master/worker, one-shot `kafka-init`; named volumes `lakehouse`, `kafka-data`, `pg-*`; healthchecks; three networks (`ingest`, `data`, `bi`). Skeleton in B10. | `docker compose --profile core up -d` → all services healthy within 3 min |
| T1.3 | A | Spark image: baked jars + Ivy cache, `spark-defaults.conf`, Python dependencies; smoke job writes and reads a Delta table at `/lakehouse/smoke` **on the cluster, with the network disconnected**. | `make spark-smoke` prints the row count and `DESCRIBE HISTORY` |
| T1.4 | A | `infra/kafka/create_topics.sh` per §4.4 (+ optional Kafka UI). | `kafka-topics --describe` matches partitions/retention |
| T1.5 | A+B | `src/straitwatch/common/`: Spark session factory (B1), config loader (`aoi.yaml`, `thresholds.yaml`), logging, `geo.py` (B6), `hashing.py` (token). | Unit tests: geo equals pure-Python math; token deterministic and keyed |
| T1.6 | C | Secrets and networks: Docker secrets for pepper and DB passwords, `.env` ignored, BI network cannot reach Kafka. | `git grep` finds no secret; `superset` container cannot connect to `kafka:9092` |

### WP2 — Ingestion (19–26 Nov)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T2.1 | A | NiFi + flow `ais_live` (§4.5): sensitive API-key parameter, subscription within 3 s, DLQ route, reconnect with back-off, flow exported to `infra/nifi/flows/`. **Time-box 1 day** → fallback Python gateway (ADR). | `ais.raw` shows continuous JSON for 10 min; no NiFi backlog; DLQ < 0.1 % |
| T2.2 | A | NiFi flow `ais_replay` with speed-factor parameter, from recordings or the 1-hour sample. | Replay of the sample at ×10 yields the exact message count in `ais.raw` in about one tenth of the recorded duration |
| T2.3 | A | Port-ops schema (`infra/postgres/init_ops.sql`) and simulator (§4.6), seeded from AIS static data or a fixture. | 5 min of simulation gives inserts, updates and deletes in all three tables; PII fields filled by Faker |
| T2.4 | A | Debezium connector (B8) + registration script. | Connector status RUNNING; one insert/update/delete each appears with `op` = `c`/`u`/`d` and a tombstone after the delete |
| T2.5 | A | **P1** NiFi flow `weather_poll` (hourly). | Hourly messages in `weather.marine.raw`; attribution noted in the repo |
| T2.6 | B | `tools/inject_late_data.py`: late, duplicate, out-of-order and bad-coordinate injector with parameters (for tests and the demo). | Unit test with a fixture produces the expected counts |

### WP3 — Bronze (22–27 Nov)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T3.1 | A | Streaming `bronze_ais` (B2): Kafka → Delta append with technical columns and `mmsi_token`, partition by `ingest_date`, checkpoint, `maxOffsetsPerTrigger` guard. | After 10 min Bronze count equals consumed Kafka offsets (reconciliation query = 0); restart the container mid-stream → no duplicates, no gaps |
| T3.2 | A | Streaming `bronze_cdc` for the three topics (raw envelope). | Counts match topic offsets; delete event and tombstone both present |
| T3.3 | A | Batch reference loader (World Port Index, MID → flag, zones) and recordings backfill path (`landing → Bronze`). | Tables populated; row counts logged |
| T3.4 | A | Maintenance job: `OPTIMIZE`, retention-aware `VACUUM`, table properties (`make maintenance`). | File count drops after `OPTIMIZE`; streaming keeps running (no conflict failures) |

### WP4 — Silver and data quality (24 Nov – 1 Dec)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T4.1 | A | `transforms/parse_ais.py`: schemas from aisstream's models, route by `MessageType`; fixtures in `tests/fixtures/`. | Unit tests incl. malformed JSON → `parse_ok = false` |
| T4.2 | A | `transforms/clean_ais.py`: sentinel → NULL (B6), MMSI regex, `time_utc` parsing, `msg_id`, `vessel_token`, `flag_mid`, `zone_id`. | One test per rule; **no exception on dirty data** (use `try_to_timestamp`, `try_cast`; ANSI-safe) |
| T4.3 | A | `silver_ais` streaming (B3) and `silver_backfill` batch **using the same functions**; insert-only MERGE on `msg_id`; quarantine split. | Parity: stream and batch outputs set-equal by `msg_id` on the sample; injected bad rows land in quarantine with reasons |
| T4.4 | A | GX context and suites (B3): `silver_ais_position_blocking`, `silver_ais_position_warn`, `silver_ais_static`, `silver_port_calls`; micro-batch runner (pandas) and batch runner (Spark); results → `gold.dq_results` and `ops.dq_results`. **P1**: Data Docs served by nginx. | Injected bad data causes a blocking failure, failing `msg_id`s are quarantined, a result row is written |
| T4.5 | A | `silver_cdc`: apply `c`/`u`/`r`/`d` ordered by `ts_ms` (B8), drop or pseudonymise contact fields, handle tombstones. | Simulator updates/deletes visible in `silver.port_calls` within 30 s; replaying Bronze rebuilds the same state |
| T4.6 | A | `silver.ais_static` (current + history) and `vault.vessel_identity` upsert. | One current row per vessel; names and call signs exist only in the vault |

### WP5 — Gold and the Lambda layers (27 Nov – 3 Dec)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T5.1 | A+B | Speed layer: `gold_rt_minute`, `gold_rt_hourly`, `vessel_last_position` → Delta and PostgreSQL upsert (B4). | Last-position query covers ≥ 95 % of active vessels; minute KPIs refresh about every 10 s |
| T5.2 | B | Batch layer `gold_batch`: exact hourly KPIs, transits at G1 by direction, congestion index; MERGE on keys; idempotent. | Re-running an hour gives an identical content hash; tests on synthetic trajectories |
| T5.3 | B | Cube with Spark SQL `GROUP BY CUBE` / grouping sets (B5) → `gold.cube_traffic`; DDL in `sql/ddl/`; registered in the Thrift Server. | Grand-total row (`gid` = all ones) equals the sums of the hourly table |
| T5.4 | B | Reconciliation (§5.4, B5): `batch_state`, `reconciliation_audit`, `gold.v_traffic_unified`, thresholds in config. | Late-data experiment creates a visible delta that disappears after the batch run; audit shows `OK → WARN/FAIL → OK` |
| T5.5 | B | **Anomaly rules**: AIS silence (scan), position jump (implied speed), loitering → `gold.anomaly_events` + PostgreSQL feed. | Synthetic fixtures trigger each rule exactly once; a replay of the sample gives reviewed events |
| T5.6 | A+B | Parity tests `tests/parity/`: same sample through streaming (`trigger(availableNow)`) and batch → equal Silver; speed vs batch KPIs within thresholds. | `make test-parity` green in CI |

### WP6 — Machine learning (27 Nov – 4 Dec)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T6.1 | B | EDA notebook on Silver (coverage map, speed distributions, lane geometry); **tune AOI, gate G1 and zones** in `config/aoi.yaml`. | Notebook with maps committed; config updated and reviewed |
| T6.2 | B | `transforms/features.py` and `ml/build_training_set.py`: distance and bearing to the gate, closing speed, `naive_eta_min` (the baseline), static joins, hour sin/cos, **P1** weather; label `minutes_to_gate` with the forward-window crossing logic (B6); gap guards; non-crossing tracks dropped. | Unit tests on eastbound, westbound and non-crossing synthetic tracks; no feature uses future data |
| T6.3 | B | Training pipeline: `Imputer`, `StringIndexer` + `OneHotEncoder`, `VectorAssembler`, `GBTRegressor` (compare `RandomForestRegressor`); **time-based split** and a manual grid on the validation window (no random cross-validation); metrics MAE, RMSE, median AE, % within ±5 min, by distance band and ship type, against the baseline → `gold.ml_eval` (B9). | Results table in `docs/results.md`; model beats the baseline overall, **or** the analysis explains why not |
| T6.4 | B+C | MLflow: params, metrics, artifacts (importance, error histogram), Delta version of the training set, git SHA; register `straitwatch_eta`; alias `challenger`; promotion script moves `champion` if MAE ≤ 0.95 × champion MAE on the latest holdout. | Two runs compared in the UI; `mlflow.spark.load_model("models:/straitwatch_eta@champion")` works in a fresh process |
| T6.5 | B | **P1** Streaming `scoring` with alias polling and hot reload → `gold.eta_predictions` and PostgreSQL. | Predictions appear for inbound vessels; moving the alias changes `model_version` within 2 min without restart |
| T6.6 | B | **P1** Drift monitor: PSI per feature and post-arrival error monitor → `ops` table and retrain trigger. | An injected speed shift raises PSI above the threshold and triggers the ML DAG |
| T6.7 | B | **P2** KMeans behaviour clusters and distance score. | Top-20 reviewed manually; documented |

### WP7 — Orchestration and MLOps (26 Nov – 4 Dec)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T7.1 | C | Airflow (`orch`): custom image (JDK, same-version `pyspark`, Spark provider, project package), LocalExecutor, PostgreSQL metadata, connections `spark_default`, `pg_serving`, `mlflow`. | UI reachable; a `SparkSubmitOperator` task runs on the cluster |
| T7.2 | C | **Master DAG `straitwatch_pipeline`** (hourly, `max_active_runs=1`, `catchup=False`; B7): task groups `checks → silver_batch → quality → gold_batch → reconcile → serve → governance`, branch on blocking DQ failure. | Full run green; re-running an interval gives identical outputs; an injected blocking failure stops downstream groups and alerts |
| T7.3 | C+B | `straitwatch_ml_daily`: build set → train → evaluate → register → promote → smoke-score; also triggered by drift. | A run creates an MLflow run and moves `champion` only when better |
| T7.4 | C | `straitwatch_governance_daily`: retention, erasure requests, catalogue-ingestion trigger, with a **dry-run** mode. | Dry-run lists what would be deleted; real run deletes and logs |
| T7.5 | C | Streaming health: heartbeat row per micro-batch in `ops.pipeline_heartbeat`; Airflow sensor + Grafana alert when stale > 2 min. | Stopping the streaming container raises the alert within 3 min |
| T7.6 | C | MLflow service: PostgreSQL backend, artifacts volume, healthcheck. | UI shows the experiments from T6.4 |

### WP8 — Restitution (1–6 Dec)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T8.1 | C | Spark Thrift Server + Superset image (`pyhive`, `thrift`, SASL handling), Spark SQL connection, datasets: `v_traffic_unified`, `cube_traffic`, `anomaly_events`, `ml_eval`, `dq_results`, `reconciliation_audit`. | SQL Lab returns cube rows; dataset previews work |
| T8.2 | C+B | **Four Superset dashboards**, exported to `infra/superset/assets/` and imported on init: (1) Executive traffic, (2) Anomalies and risk, (3) ML performance, (4) Data quality and governance. | `make superset-import` on a fresh stack recreates all four; every KPI in §1.4 appears somewhere |
| T8.3 | C | Grafana provisioning: data sources (`serving`, Prometheus), **live ops** dashboard (geomap, KPIs, anomaly feed, ETA table) and **platform health** dashboard (heartbeat, latency, DQ, reconciliation delta); alert rules (no messages for 2 min, stale heartbeat, reconciliation FAIL). | Dashboards load on a fresh stack; stopping NiFi triggers the "no messages" alert |
| T8.4 | C | **P1** Prometheus + kafka-exporter + Spark metrics; consumer-lag and streaming-rate panels. | Lag panel reacts when replay speed increases |

### WP9 — Governance, security and GDPR (1–7 Dec)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T9.1 | C | OpenMetadata (`gov`): ingest PostgreSQL (`pg-ops`, `serving`), Kafka topics, Delta tables through the Spark Thrift Server (Hive connector; fallback: Delta Lake connector), Superset, MLflow; glossary (AIS, MMSI, SOG, COG, Gate, Transit, Congestion index); `PII`/`Pseudonymous` tags; owners on all Gold tables. **Lineage**: automatic where available plus a script pushing Bronze → Silver → Gold edges from `config/lineage.yaml`. **Time-box 2 days** → fallback Marquez/OpenLineage + generated `docs/data_dictionary.md`. | Lineage from `ais.raw` to a Superset chart is visible; 100 % of Gold tables have owner and description |
| T9.2 | C | Security: access matrix below implemented in PostgreSQL grants, Superset roles, Grafana teams and Airflow roles; Docker secrets; network segmentation; **P1** Kafka SASL + ACLs on `ais.raw` (NiFi produce-only, Spark consume-only). | Negative tests documented: viewer cannot open SQL Lab or the vault; Grafana role cannot write |
| T9.3 | C+A | **GDPR pack**: pseudonymisation (Silver), retention jobs, **erasure through CDC** (B11), access-request SQL view, `docs/governance/` (ROPA, DPIA-lite, retention policy, access matrix, erasure and breach runbooks). | After the DAG run, counts by token are 0 in every table, `DESCRIBE HISTORY` shows the deletes, files are physically gone after `VACUUM`, request marked done with a timestamp |
| T9.4 | C | Governance demo script and evidence screenshots. | Scenes 6 and 8 rehearsed in ≤ 4 min together |

**Access matrix (target)**

| Role | Superset | Grafana | Lakehouse SQL | Vault | Airflow | Kafka |
|---|---|---|---|---|---|---|
| `viewer` | Executive dashboard only (aggregated Gold) | Live dashboard (viewer) | — | — | — | — |
| `analyst` | All dashboards + SQL Lab on Gold and pseudonymised Silver | Editor in own folder | Gold + Silver (pseudonymised) | — | Read | — |
| `data_engineer` | Dataset admin | Admin | Everything except the vault | — | Admin | Produce/consume per ACL |
| `dpo_auditor` | Governance dashboard | Viewer | Read-only on audit tables | **Read** | Read (governance DAG) | — |
| Service accounts (`svc_nifi`, `svc_spark`, `svc_airflow`, `svc_superset_ro`, `svc_grafana_ro`) | Least privilege per service | | | | | |

### WP10 — Hardening and deliverables (5–13 Dec)

| ID | Owner | Task | Verify |
|---|---|---|---|
| T10.1 | all | End-to-end test from a clean checkout: clone → `cp .env.example .env` → start (all, or stack by stack) → `make e2e`. | E2E green (counts through layers, DQ, Gold, reconciliation, dashboards respond) in ≤ 20 min |
| T10.2 | all | Failure drills (§12.4): Kafka down, streaming app killed, NiFi stopped, malformed schema, late burst, disk pressure. | Drill table with expected vs observed in `docs/results.md` |
| T10.3 | B | Performance and latency: throughput at replay ×1/×10/×60, end-to-end latency p50/p95, batch durations, resource use. | Numbers and plots in `docs/results.md` |
| T10.4 | all | Technical report in French, 15–20 pages (§14.2). | Two reviewers sign off; page count within range |
| T10.5 | all | Slides (10–15) with speaker notes (§14.3). | 12-minute dry run |
| T10.6 | all | Demo script, backup video, offline-replay verification (§14.4). | Three timed rehearsals, one with the network disabled |
| T10.7 | all | Individual contribution sheet (§14.5), final README, tag `v1.0`, submission export. | Submission checklist ticked; clean-clone test passes |
| T10.8 | C | Submission package check on 12 Dec (internal deadline). | Repo link, report PDF, slides, contribution sheet, demo instructions all present |

---

## 9. Repository structure

```text
straitwatch/
├── README.md                    # quick start, architecture picture, demo commands
├── Makefile                     # up-core, up-stream, stack-a..d, test, test-parity, e2e, maintenance, spark-smoke, superset-import
├── docker-compose.yml           # profiles: core, stream, serve, orch, obs   (OpenMetadata in infra/openmetadata)
├── .env.example                 # pinned versions, ports, non-secret defaults
├── secrets/                     # git-ignored: pepper, DB passwords
├── config/                      # aoi.yaml, thresholds.yaml, retention.yaml, lineage.yaml
├── infra/
│   ├── spark/                   # Dockerfile, spark-defaults.conf, warm-up job (bakes the Ivy cache)
│   ├── kafka/                   # create_topics.sh
│   ├── connect/                 # portops-cdc.json, register.sh
│   ├── nifi/                    # flows/, parameters/
│   ├── postgres/                # init_ops.sql, init_meta.sql, roles.sql
│   ├── airflow/                 # Dockerfile, requirements.txt
│   ├── mlflow/
│   ├── superset/                # Dockerfile, superset_config.py, assets/
│   ├── grafana/                 # provisioning/, dashboards/
│   ├── prometheus/
│   ├── gx/                      # Great Expectations project, Data Docs output
│   └── openmetadata/            # separate Compose project, ingestion recipes
├── src/straitwatch/
│   ├── common/                  # spark.py, config.py, geo.py, hashing.py, logging.py
│   ├── transforms/              # parse_ais.py, clean_ais.py, features.py, kpis.py   <- business logic, shared by batch and streaming
│   ├── streaming/               # app.py (one app, many queries), bronze.py, silver.py, gold_rt.py, scoring.py
│   ├── batch/                   # silver_backfill.py, gold_batch.py, cube.py, reconcile.py, maintenance.py, retention.py, erasure.py
│   ├── ml/                      # build_training_set.py, train_eta.py, evaluate.py, promote.py, drift.py
│   ├── quality/                 # suites/, runner.py
│   └── governance/              # pseudonymize.py, lineage_push.py
├── dags/                        # straitwatch_pipeline.py, straitwatch_ml_daily.py, straitwatch_governance_daily.py
├── sql/                         # ddl/, gold/ (cube.sql, unified_view.sql, reconcile.sql)
├── simulators/                  # portops_sim.py
├── tools/                       # record_ais.py, inject_late_data.py, stack.sh, contrib_report.sh
├── data/                        # sample/ (1-hour NDJSON.gz), reference/, recordings/ (git-ignored)
├── notebooks/                   # 01_eda.ipynb, 02_features_labels.ipynb, 03_model_experiments.ipynb
├── tests/                       # unit/, parity/, integration/, e2e/, fixtures/
└── docs/
    ├── architecture.md  kpi_catalog.md  data_dictionary.md  results.md  spike_ais.md  environment.md
    ├── decisions/               # ADR-001 ... (see below)
    ├── governance/              # ropa.md  dpia_lite.md  retention_policy.md  access_matrix.md  erasure_runbook.md  breach_runbook.md
    ├── validation/  evidence/   # written validation; screenshots/logs proving each Verify
    ├── report/  slides/  demo/  # French report sources, deck, demo script and backups
    └── contribution_sheet.md
```

**Initial ADRs**: 001 Lambda vs Kappa · 002 Delta on a shared volume (no object store) · 003 one streaming app, many queries · 004 NiFi for WebSocket (or gateway fallback) · 005 pseudonymisation method and key handling · 006 meridian gate for the ETA target · 007 GX in micro-batches through pandas.

---

## 10. Team organisation

### 10.1 Roles (from the brief) and backups

| Role | Member | Owns | Backup |
|---|---|---|---|
| **A — Data platform**: ingestion, lakehouse, quality | *(name)* | Compose core, NiFi, Debezium, simulators, Bronze, Silver, GX, streaming app skeleton | B for Silver/GX · C for Compose |
| **B — Analytics and ML** | *(name)* | Gold batch, cube, reconciliation, anomalies, features/labels, training, parity tests, results | A for Gold/streaming · C for MLflow |
| **C — Orchestration, visualisation, governance** | *(name)* | Airflow and DAGs, MLflow service, Superset, Grafana, OpenMetadata, security, GDPR pack, demo stacks | A for Airflow · B for dashboards |

### 10.2 Working agreements

- **Rhythm**: 15-minute daily stand-up (done / next / blocked); weekly 45-minute planning; a short demo at every gate.
- **Git**: trunk-based, short-lived branches named `feat/T4.3-silver-stream`, pull requests ≤ ~400 lines with one approval, squash merge, protected `main`, tags at gates (`g1`, `g2`, `g3`, `v1.0`).
- **Commit messages start with the task ID** (`T4.3: …`). This feeds the individual contribution sheet automatically (`tools/contrib_report.sh` groups `git log` by author and task ID).
- **Docs as you go**: every PR updates `docs/`; the report is assembled from `docs/` and `docs/evidence/` rather than written from memory at the end.
- **Pairing**: at least two cross-role pairing sessions per week (A↔C on Compose and security, A↔B on feature parity, B↔C on MLflow and dashboards) to avoid single points of failure.
- **Decisions** are recorded as ADRs; **evidence** (screenshots, logs, query outputs) is saved for every Verify check.

---

## 11. Timeline, gates and scope control

### 11.1 Capacity and effort (planning estimates)

Assumption: **≈ 20–25 focused hours per person per week** alongside other courses → **≈ 240–300 hours** for the trinôme. P0 is planned at **≈ 212 h** to keep 10–25 % buffer; P1 adds ≈ 42 h only if the gates are met.

| WP | P0 (h) | P1 (h) | | WP | P0 (h) | P1 (h) |
|---|---|---|---|---|---|---|
| WP0 Validation | 8 | — | | WP6 ML | 18 | 10 (+ P2 8) |
| WP1 Foundation | 18 | — | | WP7 Orchestration | 18 | 6 |
| WP2 Ingestion | 20 | 4 | | WP8 Restitution | 14 | 4 |
| WP3 Bronze | 14 | — | | WP9 Governance | 18 | 8 |
| WP4 Silver + DQ | 28 | 4 | | WP10 Hardening + deliverables | 34 | — |
| WP5 Gold + Lambda | 22 | 6 | | **Total** | **212** | **42** |

### 11.2 Calendar and gates

| Sprint | Dates | Focus | Gate (exit criteria) |
|---|---|---|---|
| **0** | Sun 15 – Wed 18 Nov | Validate, measure, set up (WP0) | **G0 — Tue 17 Nov**: proposal submitted · spike Go/No-Go recorded · repository and board ready |
| **1** | Thu 19 – Wed 25 Nov | Foundation, ingestion, Bronze (WP1–WP3) + Airflow/MLflow up | **G1 — Wed 25 Nov**: *walking skeleton* — replay → NiFi → Kafka → Bronze → Silver (basic) → Gold minute KPIs → Grafana panel; Debezium events in Bronze; CI green; resource use measured; demo machine chosen |
| **2** | Thu 26 Nov – Wed 2 Dec | Depth: Silver + GX, Gold batch/speed/reconcile/cube, ETA model v1, master DAG, dashboards v1 (WP4–WP8) | **G2 — Wed 2 Dec**: **all P0 data/ML paths work** — GX gate with quarantine · batch + speed + reconciliation · cube · model registered in MLflow · hourly master DAG · Superset and Grafana v1 |
| **3** | Thu 3 – Sun 6 Dec | Integrate, govern, freeze (WP9, P1 items, dashboards v2) | **G3 — Sun 6 Dec (feature freeze)**: governance pack complete · P1 items in or cut · from now on only bug fixes and documentation |
| **4** | Mon 7 – Sat 12 Dec | Prove, document, rehearse (WP10) | **G4 — Thu 10 Dec**: report v1, slides v1, rehearsal #1 within 12 min · **G5 — Sat 12 Dec (noon)**: `v1.0` tagged, clean-clone test passed, submission package complete |
| — | **Sun 13 Dec** | **Delivery deadline** | Buffer only — do not plan work here |

**Sprint detail**

- **Sprint 0** — A: T0.2 spike, T0.4 recorder (after validation) · B: refine proposal and KPI catalogue, study aisstream models · C: T0.3, T0.5, research Kafka KRaft and NiFi 2 HTTPS setup.
- **Sprint 1** — A: T1.2–T1.4, T2.1–T2.4, T3.1–T3.2 · B: T1.5 (with A), T2.6, T4.1 (with A), start T6.1 on recordings · C: T1.1, T1.6, T7.1, T7.6, first Grafana panel.
- **Sprint 2** — A: T3.3–T3.4, T4.2–T4.6 · B: T5.1–T5.5, T6.2–T6.4 · C: T7.2–T7.5, T8.1–T8.3 (v1).
- **Sprint 3** — A: T5.6, restart/recovery hardening, P1 (T2.5, Data Docs) · B: T6.5–T6.6 (P1), results draft · C: T9.1–T9.4, T8.2 final, T8.4 (P1).
- **Sprint 4** — all: T10.1–T10.8.

**Report schedule** (the report is built from `docs/`): drafts per owner 1–5 Dec as components finish → integration and figures 6–8 Dec → peer review 9–10 Dec → polish 11 Dec → final 12 Dec.

### 11.3 Scope control

- **Never cut**: Lambda reconciliation, Great Expectations gate with quarantine, Spark SQL cube, Airflow master DAG, MLflow registry, Superset + Grafana, catalogue basics, erasure demo.
- **Cut order if behind** (decide at each gate): P2 → Prometheus (T8.4) → Kafka ACLs → streaming scoring (keep batch scoring and the predictions table) → weather enrichment → drift monitor → SCD2 history.
- **Rules**: no new feature after G3 · work in progress ≤ 2 tasks per person · if a gate is missed by more than one day, apply the cut order immediately · record each cut as an ADR so the report states it as a limit.

---

## 12. Testing, acceptance and SLOs

### 12.1 Test pyramid

| Level | What | Tooling | When |
|---|---|---|---|
| Unit | Transform functions (parse, clean, geo, features, labels, KPIs) on fixtures incl. dirty data and synthetic trajectories | `pytest` + local Spark session fixture | every commit |
| Contract | AIS message schema and Debezium envelope against saved samples | JSON-schema checks in tests | every commit |
| Parity | Same sample through streaming (`availableNow`) and batch → equal Silver; speed vs batch KPIs within thresholds | `make test-parity` | PRs touching `transforms/` |
| Integration | Reduced Compose stack with a 10 k-message sample: Kafka → Bronze → Silver → Gold | `docker compose` profile + pytest | nightly / before gates |
| End to end | `make e2e`: replay one hour at ×60, assert counts per layer, GX result rows, Gold tables, reconciliation, dashboard/API responses | scripts + pytest | before gates and release |
| Failure drills | §12.4 | manual script + evidence | before G4 |

### 12.2 SLOs and acceptance targets (targets to calibrate after the first measurements; report actuals honestly)

| Area | Target | Measured by |
|---|---|---|
| Ingestion completeness | Bronze rows = Kafka consumed offsets (0 difference) over a 1-hour run, also after a container restart | reconciliation query |
| End-to-end latency | p95 ≤ 45 s (event time → Gold_rt commit) at replay ×1; degradation documented at ×10 and ×60 | `ops.latency_e2e` |
| Throughput | Sustained replay at ×10 without growing lag (set the absolute figure from the spike) | Spark UI input rate, consumer lag |
| Data quality | Blocking suite pass ≥ 99 % on the live feed; quarantine reasons reported | `gold.dq_results` |
| Reconciliation | After the batch run: messages Δ ≤ 1 %, vessels Δ ≤ 5 %; with injected late data the delta is visible and explained | `gold.reconciliation_audit` |
| ML | MAE ≤ 0.85 × baseline MAE on the held-out final days (target); scoring latency ≤ 10 s | `gold.ml_eval`, MLflow |
| Orchestration | Master DAG green; re-run of an interval gives an identical content hash; one hour of data processed in < 10 min | Airflow, hash check |
| Governance | 100 % of Gold tables have owner, description and tags; PII columns tagged; erasure demo < 5 min and verified; negative access tests pass | OpenMetadata, tests |
| Recovery | After killing the streaming container it resumes from its checkpoint within 2 min, no duplicates (`msg_id` unique) | drill 2 |
| Demo | Full chain in ≤ 12 min, scripted, with an offline fallback | three rehearsals |

### 12.3 P0 acceptance checklist (traceable to the brief)

- [ ] Ingestion works from NiFi **and** Debezium into Kafka (live and replay modes)
- [ ] Bronze is lossless and carries ingest timestamp and source; counts reconcile with Kafka
- [ ] Silver is cleaned, deduplicated, typed; Great Expectations validates at entry; rejects are quarantined with reasons
- [ ] Speed layer and batch layer both run; unified view + audit table demonstrate reconciliation in Gold
- [ ] Spark SQL cube is queryable through the Thrift Server and Superset
- [ ] MLlib model trained with feature engineering, evaluated against a baseline, tracked and registered in MLflow
- [ ] One Airflow DAG orchestrates the whole chain; ML and governance DAGs exist
- [ ] Superset dashboards (4) and Grafana real-time monitoring (2 dashboards + alerts) are provisioned as code
- [ ] Metadata catalogue shows tables, tags, glossary and lineage; RBAC and secrets are in place
- [ ] GDPR: pseudonymisation, retention job, erasure-through-CDC demonstrated, ROPA and DPIA-lite written
- [ ] `docker compose` from a clean clone works; README and sample data present
- [ ] Report, slides, live demo and contribution sheet delivered

### 12.4 Failure drills

| # | Drill | Action | Expected behaviour |
|---|---|---|---|
| 1 | Kafka restart | `docker restart kafka` | NiFi retries; Bronze resumes; offset reconciliation shows no loss |
| 2 | Streaming app killed | `docker kill spark-streaming`, then restart | Recovery from checkpoints; no duplicate `msg_id`; stale-heartbeat alert fires |
| 3 | NiFi stopped | stop the container for 5 min | "No messages" alert; flow resumes; gap visible in the coverage panel |
| 4 | Malformed messages | publish non-JSON and wrong-schema JSON | DLQ or quarantine with a reason; streams keep running |
| 5 | Late burst | inject 10 % messages delayed 10–45 min | Speed layer undercounts; batch corrects; audit goes `WARN → OK` |
| 6 | Bad data | inject 5 % invalid coordinates | Blocking suite fails; rows quarantined; DAG branch alerts |
| 7 | Schema drift | add an unknown field | Bronze keeps raw; Silver ignores the field; warning suite notes it |
| 8 | Model rollback | move alias `champion` back one version | Scoring reloads the previous version within 2 min |
| 9 | Erasure request | insert into `erasure_requests` | Verified deletion across layers, `VACUUM` removes files |
| 10 | Resource pressure | replay at ×60 for 10 min | Lag grows then drains, or the limit is documented honestly |

---

## 13. Risk register

Likelihood / impact: **L**ow · **M**edium · **H**igh.

| ID | Risk | L | I | Mitigation | Fallback | Owner |
|---|---|---|---|---|---|---|
| R1 | Validation delayed or subject refused or duplicated | M | H | Submit now; keep Plan B ready (no development before validation) | Switch to B1/B2/B3 (§3.3) | all |
| R2 | aisstream feed unavailable or too thin | M | H | Spike Go/No-Go; replay-first design; recorder with retries | Other AOI/feed, or Plan B dataset | A |
| R3 | Thin history when ML work starts | M | M | Recorder starts at validation; train on what exists and say so | Plan B data for the ML part only | B |
| R4 | Not enough RAM to run everything | H | M | Profiles, caps, stack-by-stack demo, measure at G1 | Stronger demo machine; drop optional services | C |
| R5 | NiFi WebSocket flow unstable | M | M | Time-box 1 day; reconnect with back-off | Python gateway + NiFi for replay/weather (ADR) | A |
| R6 | Debezium/PostgreSQL setup problems | M | M | Time-box; follow the official PostgreSQL connector setup | NiFi's embedded Debezium CDC processor if available, or documented snapshot polling | A |
| R7 | Delta commit conflicts and small files | M | M | Ownership rule (streaming last 3 h, batch older); `OPTIMIZE`; retries | Longer triggers; separate partitions | A |
| R8 | GX too slow in micro-batches or Spark 4 incompatibility | M | M | pandas micro-batches; GX ≥ 1.19; time-box | Row-level Spark rules in streaming + GX on batch only (ADR) | A |
| R9 | Spark 4 ANSI mode surprises on dirty data | M | L | `try_*` functions, dirty-data fixtures | Job-level `spark.sql.ansi.enabled=false` (ADR) | A |
| R10 | ML does not beat the baseline | M | M | Baseline-aware features, time-based evaluation, honest reporting | Alternative target (e.g. speed in 10 min) or Plan B ML | B |
| R11 | OpenMetadata too heavy or complex | H | M | Separate profile, 2-day time-box, ingest beforehand | Marquez/OpenLineage + generated data dictionary | C |
| R12 | Airflow 3 / provider API differences | M | M | Use 3.x docs, minimal operators, pinned versions | `BashOperator` + `spark-submit` | C |
| R13 | Superset ↔ Thrift Server connectivity (SASL, catalogue) | M | M | NOSASL, register tables at start, custom image | Export Gold to the PostgreSQL serving schema and point Superset there | C |
| R14 | Batch and streaming logic drift apart | M | H | Shared transforms, parity tests in CI | Freeze logic after G2 | A+B |
| R15 | Demo failure (network, resources) | M | H | Replay mode, stacks, backup video, three rehearsals | Pre-recorded walkthrough and screenshots | all |
| R16 | Time and availability (other courses) | H | H | MVP-first, cut order, gates, daily stand-up, buffer | Apply cut order | all |
| R17 | GDPR claims not demonstrable | L | M | Real erasure demo with evidence | Reduce to pseudonymisation + retention (documented) | C |
| R18 | Third-party terms (aisstream, Open-Meteo) | L | M | Respect terms, attribution, no redistribution of full recordings | Ship sample + generator only | A |
| R19 | Secrets leaked in Git | L | H | `.env` ignored, pre-commit secret scan, review | Rotate keys | C |
| R20 | Single point of failure inside the trinôme | M | M | Backups, pairing, ADRs, visible board | Re-balance at gates | all |

---

## 14. Deliverables plan

### 14.1 Deliverable 1 — Git repository (README, docker-compose, dataset or generator)

**Contents**: `README.md` · `docker-compose.yml` with profiles · `.env.example` · `data/sample/` (a 1-hour replay file ≤ 10 MB) · generators (`tools/record_ais.py`, `simulators/portops_sim.py`) · `docs/` · tests and CI · licence and attributions (aisstream terms, Open-Meteo CC BY 4.0).

**README outline**: 1 What and why (five lines) · 2 Architecture picture · 3 Quick start · 4 Modes (replay / live) · 5 Services and ports · 6 Demo scenes · 7 Tests · 8 Governance and GDPR · 9 Known limits · 10 Team and contributions.

**Quick start the grader should be able to run**

```bash
git clone <repo> && cd straitwatch
cp .env.example .env && make secrets      # generates the pepper and DB passwords into ./secrets
make up-core up-stream                    # Kafka, NiFi, Debezium, Spark, PostgreSQL, Grafana + streaming app
make replay SPEED=10                      # replays the bundled sample (works offline)
make up-serve up-orch                     # Thrift Server, Superset, Airflow, MLflow (RAM permitting)
make e2e                                  # end-to-end check
```

### 14.2 Deliverable 2 — Technical report (French, 15–20 pages)

Assemble from `docs/` and `docs/evidence/`; start drafting on 1 Dec. Page budget:

| § | Title (French) | Pages | Content | Source in repo | Owner |
|---|---|---|---|---|---|
| 1 | Introduction et contexte | 1 | Problem, value, scope | §1 | all |
| 2 | Problématique, parties prenantes, indicateurs | 1 | Decisions, KPI catalogue | `docs/kpi_catalog.md` | B |
| 3 | Données et ingestion | 1.5 | Sources, volumes, NiFi/Debezium, recording | §4, `docs/spike_ais.md` | A |
| 4 | Architecture : Lambda vs Kappa et médaillon | 3 | Diagram, justification, **limits**, reconciliation | §5 | A+B |
| 5 | Lakehouse et qualité des données | 1.5 | Delta layers, GX rules, quarantine, results | §7, `gold.dq_results` | A |
| 6 | Analytics : cube et indicateurs | 1 | Spark SQL cube, unified view | `sql/gold/` | B |
| 7 | Machine Learning | 2 | Features, label, model, evaluation, error analysis | `docs/results.md`, notebooks | B |
| 8 | MLOps et orchestration | 1.5 | DAGs, MLflow, promotion, drift | WP7 | C |
| 9 | Restitution | 1 | Superset and Grafana (screenshots, usage) | WP8 | C |
| 10 | Gouvernance, sécurité et RGPD | 2 | Catalogue, lineage, RBAC, pseudonymisation, retention, erasure, ROPA | `docs/governance/` | C |
| 11 | Résultats et évaluation | 1.5 | SLO table, latency, drills | `docs/results.md` | all |
| 12 | Limites et perspectives | 1 | Lambda limits, single node, data; Kappa/cluster/geo extensions | §5.2, §13 | all |
| 13 | Conclusion | 0.5 | | | all |
| | **Total** | **19.5** | Annexes (contribution sheet, commands, config excerpts, ADR list) are not counted | | |

**Figures to prepare**: architecture diagram · medallion table · reconciliation chart (speed vs batch delta before/after the batch run) · GX Data Docs failure screenshot · ML error by distance band vs baseline · MLflow runs and registry · Airflow DAG graph · Superset and Grafana screens · OpenMetadata lineage · erasure evidence (`DESCRIBE HISTORY`, counts before/after).

**Writing rules**: every claim points to a measured number, a screenshot or a repo path; limits are stated plainly (history length, single node, replay vs live, ML result); use the same terms as the brief (médaillon, couche vitesse, couche batch, réconciliation).

### 14.3 Deliverable 3 — Slides (10–15, French)

| # | Slide | Key message | Visual |
|---|---|---|---|
| 1 | Titre et équipe | StraitWatch, roles A/B/C | Photo or map of the Strait |
| 2 | Problème et valeur | Who decides what, with which indicators | Stakeholder → decision table |
| 3 | Données et volumes | Live AIS + CDC + history; measured msg/s | Spike chart |
| 4 | Architecture Lambda + médaillon | Two paths, one lakehouse | Diagram |
| 5 | Pourquoi Lambda — et ses limites | Justified choice, limits and mitigations | Limits table |
| 6 | Ingestion | NiFi, Debezium, Kafka | NiFi canvas screenshot |
| 7 | Lakehouse et qualité | Bronze/Silver/Gold, GX gate, quarantine | Data Docs screenshot |
| 8 | Vitesse vs batch | Reconciliation delta before/after | Delta chart |
| 9 | Machine Learning | ETA to gate vs physics baseline | Error by distance band |
| 10 | MLOps | Airflow master DAG, MLflow registry | DAG graph + registry |
| 11 | Restitution | Superset (decide) and Grafana (watch) | Two screenshots |
| 12 | Gouvernance et RGPD | Catalogue, lineage, erasure | Lineage graph |
| 13 | Résultats, limites, perspectives | SLO table, honest limits | SLO table |
| 14 | Démonstration live puis questions | Scenes 1–9 | — |

### 14.4 Deliverable 4 — Live demonstration (12 minutes)

Each member narrates and drives **their own scenes**. Replay mode is the default; the live feed is shown only if the venue network is reliable.

| Time | Scene (stack) | Actions | Proof on screen | Fallback |
|---|---|---|---|---|
| 0:00–0:45 | 1 Start state (A) | `docker compose ps`; Grafana live map already running at replay ×5 | Healthy services, moving vessels | Screenshot |
| 0:45–2:15 | 2 Ingestion (A) | NiFi canvas and provenance; Kafka UI rate; update a port call in PostgreSQL | Event on `portops.public.port_calls` within seconds | Pre-recorded clip |
| 2:15–3:30 | 3 Quality (A) | `inject_late_data.py --bad-coords-pct 5` | GX blocking failure, quarantine rows with reasons, Data Docs | Screenshots |
| 3:30–5:15 | 4 Lambda (B = A + `orch`) | `inject_late_data.py --late-pct 8` → Grafana shows the speed vs batch delta → trigger `straitwatch_pipeline` in Airflow → delta shrinks; show the `source` column of the unified view | Audit table `WARN → OK` | Show a pre-run DAG run |
| 5:15–6:30 | 5 ML (B) | MLflow run comparison, registry alias `champion`; ETA predictions on the map (P1: alias rollback) | MAE vs baseline chart | Static screenshots |
| 6:30–8:00 | 6 GDPR erasure (B) | Insert an erasure request → `straitwatch_governance_daily` in Airflow → verification query and `DESCRIBE HISTORY` | Counts by token = 0; files gone after `VACUUM` | Pre-run evidence |
| 8:00–9:15 | 7 BI (C = A + `serve`) | Superset executive dashboard; cube slice by ship type × hour; anomalies dashboard; log in as `viewer` (no SQL Lab, no vault) | Filters and drill-down work; access denied for the viewer | Screenshots |
| 9:15–10:45 | 8 Catalogue (D = `gov`) | OpenMetadata lineage `ais.raw → … → dashboard`, PII tags, glossary, owners | Lineage graph with tags | Screenshots |
| 10:45–12:00 | 9 Wrap-up | SLO table, limits, next steps | Results slide | — |

**Stack switching**: A = `core` + `stream` (Grafana included) · B = A + `orch` · C = A + `serve` (stop `orch`) · D = `gov` alone (metadata ingested beforehand). On a ≥ 32 GB machine everything except `gov` stays up. Start the next stack's missing services in the background during the previous scene.

**Pre-flight checklist (T-30 min)**: machine plugged in and Docker memory set · `make stack-a` running and replay warmed for 10 min · one labelled browser tab per tool, logged in as the right role (Grafana first; Superset, Airflow, MLflow when their stack comes up) · Airflow DAG unpaused · OpenMetadata pre-ingested · terminals labelled · **offline test done** · backup video and screenshots on a USB drive.

### 14.5 Deliverable 5 — Individual contribution sheet

One sheet per member, generated from evidence and checked by the team (`tools/contrib_report.sh` summarises `git log` by author and task ID).

| Field | Content |
|---|---|
| Member / role | Name, A/B/C |
| Tasks completed | T-IDs with one-line outcome |
| Pull requests / commits | Links or counts, main modules owned |
| Documentation | Report sections, ADRs, runbooks authored |
| Slides and demo | Slides and scenes presented |
| Cross-role help | Pairing sessions, reviews, backups covered |
| Estimated share | % of total effort, agreed by the three members |
| Evidence | Links to `docs/evidence/` items |

### 14.6 Submission checklist (internal deadline Sat 12 Dec, noon)

- [ ] Repository link and tag `v1.0` (commit hash recorded in the report)
- [ ] README, `.env.example`, `docker-compose.yml`, sample data and generators present
- [ ] Clean-clone test passed on a machine that never ran the project
- [ ] Report PDF (15–20 pages) and its sources
- [ ] Slides (10–15) in PPTX and PDF
- [ ] Contribution sheets (three) signed
- [ ] Demo instructions and backup video link
- [ ] Attributions: aisstream, Open-Meteo (CC BY 4.0), third-party licences

---

## Appendix A — Fiche de proposition (à remettre pour validation, 1 page)

> Copier le bloc ci-dessous dans un document d'une page (Word ou PDF) et compléter les crochets.

**EMSI — Projet « Processus Décisionnel BigData » — Fiche de proposition**
Date : 15/11/2026 · Trinôme : [Prénom NOM — rôle A] · [Prénom NOM — rôle B] · [Prénom NOM — rôle C] · Encadrant : [Nom]

**1. Titre et problème métier**
**StraitWatch — plateforme décisionnelle Lambda de surveillance du trafic maritime du détroit de Gibraltar et des approches de Tanger Med.**
Les autorités portuaires et les centres de surveillance du trafic ont besoin d'une vue unifiée, temps réel et historique, pour (a) anticiper les arrivées (ETA) et planifier pilotage et remorquage, (b) détecter tôt les comportements anormaux (silence AIS, saut de position, stationnement suspect) et (c) analyser la capacité et la congestion.

**2. Sources de données**

| Source | Nature | Volumétrie estimée | Mode d'accès |
|---|---|---|---|
| S1 — Flux AIS (aisstream.io) | Messages JSON de positions et de données statiques des navires du détroit | ≈ 10–60 msg/s, soit 1 à 5 millions de messages par jour (à confirmer par un test d'une heure) | **Flux** WebSocket (NiFi → Kafka) |
| S2 — Base opérationnelle PostgreSQL « port_ops » | Escales, registre des navires, demandes d'effacement (données simulées de façon réaliste à partir de navires réellement observés) | ≈ 10–100 changements par minute | **CDC** (Debezium → Kafka) |
| S3 — Historique et référentiels | Enregistrements AIS rejoués, World Port Index, table MID/pavillons, météo marine Open-Meteo (usage non commercial) | Historique ≥ 14 jours (dizaines de millions de messages) ; référentiels de faible volume | Fichiers / API (batch) |

**3. Architecture : Lambda, organisée en médaillon (Delta Lake)**
Choix **Lambda** : gros historique accumulé (recalculs exacts, cube, entraînement) et besoin de faible latence (carte en direct, alertes, ETA). Couche vitesse : Spark Structured Streaming ; couche batch : Spark + Airflow ; **réconciliation dans Gold** (vue unifiée et table d'audit). Limites assumées : double chemin (atténué par un code de transformation unique partagé), comptages distincts approximatifs côté streaming, données tardives. Kappa écarté comme choix principal (rétention Kafka et coût du rejeu en local) ; le retraitement reste possible depuis Bronze.

**4. Question prédictive / analytique et indicateurs de décision**
Prédictif : *dans combien de minutes un navire franchira-t-il une « porte » virtuelle du détroit ?* (régression Spark MLlib GBT, comparée à la baseline distance ÷ vitesse). Analytique : transits par heure, type et sens (cube Spark SQL), indice de congestion, anomalies. Indicateurs : erreur d'ETA (MAE), transits/heure, congestion, nombre d'anomalies, taux de qualité, écart vitesse/batch, latence de bout en bout.

**5. Données personnelles et mesures RGPD**
Les identifiants de navires de plaisance ou de pêche (MMSI, nom) peuvent identifier une personne physique ; la base *port_ops* contient des contacts (agents, commandants) simulés. Mesures : minimisation, pseudonymisation par hachage à clé (coffre séparé), contrôle d'accès par rôles, durées de conservation (Bronze 30 jours, Silver 12 mois, Gold 24 mois), **droit à l'effacement propagé par CDC** (Delta DELETE + VACUUM), registre des traitements (art. 30), analyse d'impact allégée, catalogue de métadonnées avec étiquettes PII. Référence complémentaire : loi marocaine 09-08 (CNDP).

**6. Trinôme, répartition des rôles et stack**
Rôles : **A** — ingestion, lakehouse, qualité : [nom] · **B** — analytics et ML : [nom] · **C** — orchestration, visualisation, gouvernance : [nom].
Stack : NiFi, Kafka (KRaft), Debezium, Spark 4.1 + Delta Lake, Great Expectations, Spark SQL / MLlib, Airflow, MLflow, Superset, Grafana, OpenMetadata ; **Docker Compose en local** (profils), démonstration possible hors ligne en mode rejeu.

---

## Appendix B — Config and code skeletons

### B0. Test status (what was actually executed)

These skeletons were prepared on 15 November 2026. Logic that can run without Docker was **executed in a sandbox**; everything that needs Kafka, Delta jars or the other services is an **untested skeleton** to be validated in the T1.x–T9.x tasks.

| Status | Items |
|---|---|
| ✅ **Executed** — PySpark 4.1.3 (local, Java 21, ANSI mode on) | Haversine and bearing against pure-Python math · AIS sentinel → NULL cleaning · `msg_id` deduplication · token hashing · meridian-gate ETA labels (eastbound, westbound, non-crossing tracks) · `CUBE` with `grouping_id` · streaming window with `approx_count_distinct` in `update` mode with `foreachBatch` · `dropDuplicatesWithinWatermark` · ANSI-safe header lookup (`try_element_at`) · MLlib pipeline (`Imputer`, `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `GBTRegressor`) with time-ordered split |
| ✅ **Executed** — Great Expectations Core 1.25.0 | Validation of a pandas micro-batch **and** of a Spark 4.1.3 DataFrame; extraction of failing `msg_id`s with `result_format=COMPLETE` |
| ✅ **Confirmed gotchas** | `arr[0]` on an empty array and `to_timestamp('')` both **raise** in Spark 4.1.3 under ANSI; `try_element_at` and `try_to_timestamp` return NULL instead. Exact `count(DISTINCT …)` in a **streaming** aggregation is **rejected** ("Distinct aggregations are not supported on streaming DataFrames/Datasets"), which is why the speed layer uses `approx_count_distinct` |
| ⚠ **Untested skeletons** | Kafka source/Delta sink, Delta `MERGE`, Airflow DAG, Debezium connector, Compose file, MLflow calls, unified view/reconciliation SQL, erasure SQL |

### B1. Spark session factory (untested)

```python
# src/straitwatch/common/spark.py
from pyspark.sql import SparkSession

def get_spark(app_name: str) -> SparkSession:
    """Delta and Kafka jars are baked into the image (no --packages at runtime).
    Cluster settings come from spark-defaults.conf, so the same code runs in tests with a local master."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())
```

### B2. Bronze: Kafka → Delta (select logic executed; Kafka/Delta parts untested)

```python
# src/straitwatch/streaming/bronze.py
from pyspark.sql import functions as F

def start_bronze_ais(spark, kafka_servers: str, pepper: str, root: str = "/lakehouse"):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", kafka_servers)
           .option("subscribe", "ais.raw")
           .option("startingOffsets", "earliest")      # first run only; the checkpoint takes over afterwards
           .option("includeHeaders", "true")
           .option("maxOffsetsPerTrigger", 200000)
           .option("failOnDataLoss", "false")
           .load())
    bronze = raw.select(
        F.col("value").cast("string").alias("payload"),
        # ANSI-safe: headers[0] raises INVALID_ARRAY_INDEX on an empty array (confirmed)
        F.coalesce(F.expr("cast(try_element_at(filter(headers, h -> h.key = 'source'), 1).value as string)"),
                   F.lit("aisstream")).alias("source"),
        F.col("topic").alias("kafka_topic"), F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingest_ts"),
        F.to_date(F.current_timestamp()).alias("ingest_date"),
        # technical key used for erasure; the pepper comes from a Docker secret and is never logged
        F.substring(F.sha2(F.concat_ws("|", F.lit(pepper), F.col("key").cast("string")), 256), 1, 16).alias("mmsi_token"),
    )
    return (bronze.writeStream.format("delta").queryName("bronze_ais")
            .partitionBy("ingest_date")
            .option("checkpointLocation", f"{root}/_checkpoints/bronze_ais")
            .trigger(processingTime="5 seconds")
            .start(f"{root}/bronze/ais_raw"))
```

### B3. Silver with a Great Expectations gate (GX API executed; Delta parts untested)

```python
# src/straitwatch/quality/runner.py — tested with GX Core 1.25.0 (pandas and Spark)
import great_expectations as gx
import great_expectations.expectations as gxe

RESULT_FORMAT = {"result_format": "COMPLETE", "unexpected_index_column_names": ["msg_id"]}

def blocking_expectations(suite):
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="msg_id"))
    suite.add_expectation(gxe.ExpectColumnValuesToBeUnique(column="msg_id"))
    suite.add_expectation(gxe.ExpectColumnValuesToMatchRegex(column="mmsi", regex=r"^[2-7]\d{8}$"))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="event_ts"))
    suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="lat", min_value=-90, max_value=90))
    suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="lon", min_value=-180, max_value=180))
    # warning suite (separate): e.g. ExpectColumnValuesToNotBeNull(column="sog_kn", mostly=0.9)

def make_validation(name: str):
    context = gx.get_context(mode="ephemeral")   # use mode="file" when Data Docs are needed (P1)
    ds = context.data_sources.add_pandas(f"{name}_ds")
    bd = ds.add_dataframe_asset("batch").add_batch_definition_whole_dataframe("whole")
    suite = context.suites.add(gx.ExpectationSuite(name=name))
    blocking_expectations(suite)
    return context.validation_definitions.add(gx.ValidationDefinition(name=f"vd_{name}", data=bd, suite=suite))

def failing_ids(result, key: str = "msg_id") -> set:
    ids = set()
    for r in result.results:
        if not r.success:
            for x in (r.result.get("unexpected_index_list") or []):
                ids.add(x[key] if isinstance(x, dict) else x)
    return ids
```

```python
# src/straitwatch/streaming/silver.py — UNTESTED skeleton (Delta MERGE, foreachBatch)
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from straitwatch.transforms.parse_ais import parse_positions     # shared with the batch job
from straitwatch.transforms.clean_ais import clean_positions      # shared with the batch job
from straitwatch.quality.runner import failing_ids, RESULT_FORMAT

def silver_positions_batch(spark, validation, root, pepper):
    def _process(batch_df, batch_id):
        cleaned = clean_positions(parse_positions(batch_df), pepper).dropDuplicates(["msg_id"]).persist()
        # raw MMSI is only used transiently in memory for validation; it is never written to Silver
        pdf = cleaned.select("msg_id", "mmsi", "lat", "lon", "event_ts").toPandas()   # a micro-batch is small
        result = validation.run(batch_parameters={"dataframe": pdf}, result_format=RESULT_FORMAT)
        bad_ids = list(failing_ids(result))
        bad = cleaned.filter(F.col("msg_id").isin(bad_ids))
        good = cleaned.filter(~F.col("msg_id").isin(bad_ids)).drop("mmsi")
        (DeltaTable.forPath(spark, f"{root}/silver/ais_position").alias("t")
            .merge(good.alias("s"), "t.msg_id = s.msg_id")     # insert-only: duplicates across batches are ignored
            .whenNotMatchedInsertAll().execute())
        bad.withColumn("dq_reasons", F.lit(["gx_blocking_failed"])).write.format("delta") \
           .mode("append").save(f"{root}/silver/ais_quarantine")
        # write_dq_result(result, batch_id) -> gold.dq_results and PostgreSQL ops.dq_results
        cleaned.unpersist()
    return _process

# query:
# (spark.readStream.format("delta").option("skipChangeCommits", "true").load(f"{root}/bronze/ais_raw")
#       .writeStream.foreachBatch(silver_positions_batch(spark, validation, root, pepper))
#       .option("checkpointLocation", f"{root}/_checkpoints/silver_ais")
#       .trigger(processingTime="10 seconds").queryName("silver_ais").start())
```

Notes: add the batch's distinct `event_date` values to the MERGE condition so Delta can prune partitions; per-rule `dq_reasons` can be derived from the expectation type of each failing result.

### B4. Gold speed layer (window logic executed; Delta/PostgreSQL parts untested)

```python
# src/straitwatch/streaming/gold_rt.py
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

def start_gold_rt_minute(spark, root, upsert_pg):
    src = spark.readStream.format("delta").option("skipChangeCommits", "true").load(f"{root}/silver/ais_position")
    agg = (src.withWatermark("event_ts", "2 minutes")
              .groupBy(F.window("event_ts", "1 minute").alias("w"), "zone_id", "ship_type_group")
              .agg(F.count("*").alias("msgs"),
                   F.approx_count_distinct("vessel_token", 0.02).alias("vessels_approx"),   # exact distinct is not available in streaming aggregations
                   F.avg("sog_kn").alias("avg_sog_kn"), F.max("sog_kn").alias("max_sog_kn"))
              .select(F.col("w.start").alias("minute_ts"), "zone_id", "ship_type_group",
                      "msgs", "vessels_approx", "avg_sog_kn", "max_sog_kn"))

    def _merge(df, batch_id):
        (DeltaTable.forPath(spark, f"{root}/gold/traffic_minute_rt").alias("t")
            .merge(df.alias("s"),
                   "t.minute_ts = s.minute_ts AND t.zone_id = s.zone_id AND t.ship_type_group = s.ship_type_group")
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        upsert_pg(df, batch_id)     # PostgreSQL rt.kpi_minute: psycopg2 execute_values ... ON CONFLICT DO UPDATE

    return (agg.writeStream.outputMode("update").foreachBatch(_merge).queryName("gold_rt_minute")
            .option("checkpointLocation", f"{root}/_checkpoints/gold_rt_minute")
            .trigger(processingTime="10 seconds").start())

def last_position_batch(spark, root):
    def _fn(df, batch_id):
        w = Window.partitionBy("vessel_token").orderBy(F.col("event_ts").desc())
        latest = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
        (DeltaTable.forPath(spark, f"{root}/gold/vessel_last_position").alias("t")
            .merge(latest.alias("s"), "t.vessel_token = s.vessel_token")
            .whenMatchedUpdateAll(condition="s.event_ts > t.event_ts")
            .whenNotMatchedInsertAll().execute())
    return _fn
```

`ship_type_group` and `zone_id` are denormalised into Silver at ingest time (latest static data, `UNKNOWN` if the vessel's static message has not arrived yet). The batch layer re-derives them with an *as-of* join over the full static history — one more legitimate source of speed/batch difference to document.

### B5. SQL: cube, unified view, reconciliation

```sql
-- sql/gold/cube.sql — CUBE + grouping_id executed on Spark 4.1.3 (5 dimensions = 32 grouping sets: use GROUPING SETS for the real table)
CREATE OR REPLACE TABLE gold.cube_traffic USING DELTA AS
WITH s AS (
  SELECT to_date(event_ts) AS day, hour(event_ts) AS hour_of_day, zone_id, ship_type_group, flag_mid,
         vessel_token, sog_kn
  FROM silver.ais_position)
SELECT day, hour_of_day, zone_id, ship_type_group, flag_mid,
       count(*) AS msgs, count(DISTINCT vessel_token) AS vessels, avg(sog_kn) AS avg_sog_kn,
       grouping_id(day, hour_of_day, zone_id, ship_type_group, flag_mid) AS gid
FROM s
GROUP BY GROUPING SETS ((day, zone_id, ship_type_group),
                        (hour_of_day, zone_id, ship_type_group),
                        (day, flag_mid),
                        (day),
                        ());
```

```sql
-- sql/gold/unified_view.sql — UNTESTED
CREATE OR REPLACE VIEW gold.v_traffic_unified AS
WITH wm AS (SELECT coalesce(max(watermark_ts), TIMESTAMP '1970-01-01 00:00:00') AS t
            FROM gold.batch_state WHERE layer = 'batch')
SELECT 'batch' AS source, b.hour_ts, b.zone_id, b.ship_type_group, b.msgs, b.vessels, b.avg_sog_kn
FROM gold.traffic_hourly_batch b CROSS JOIN wm WHERE b.hour_ts < wm.t
UNION ALL
SELECT 'speed' AS source, r.hour_ts, r.zone_id, r.ship_type_group, r.msgs, r.vessels_approx AS vessels, r.avg_sog_kn
FROM gold.traffic_hourly_rt r CROSS JOIN wm WHERE r.hour_ts >= wm.t;
```

```sql
-- sql/gold/reconcile.sql — UNTESTED; {t0}, {t1} and thresholds are injected by batch/reconcile.py
CREATE OR REPLACE TEMP VIEW j AS
SELECT b.hour_ts,
       sum(b.msgs) AS b_msgs, sum(r.msgs) AS s_msgs,
       sum(b.vessels) AS b_vessels, sum(r.vessels_approx) AS s_vessels
FROM gold.traffic_hourly_batch b
JOIN gold.traffic_hourly_rt r
  ON b.hour_ts = r.hour_ts AND b.zone_id = r.zone_id AND b.ship_type_group = r.ship_type_group
WHERE b.hour_ts >= TIMESTAMP '{t0}' AND b.hour_ts < TIMESTAMP '{t1}'
GROUP BY b.hour_ts;

INSERT INTO gold.reconciliation_audit
SELECT current_timestamp(), hour_ts, hour_ts + INTERVAL 1 HOUR, 'msgs', s_msgs, b_msgs,
       abs(s_msgs - b_msgs) / nullif(b_msgs, 0) AS rel_diff,
       CASE WHEN abs(s_msgs - b_msgs) / nullif(b_msgs, 0) <= {msgs_ok} THEN 'OK'
            WHEN abs(s_msgs - b_msgs) / nullif(b_msgs, 0) <= {msgs_warn} THEN 'WARN' ELSE 'FAIL' END
FROM j
UNION ALL
SELECT current_timestamp(), hour_ts, hour_ts + INTERVAL 1 HOUR, 'vessels', s_vessels, b_vessels,
       abs(s_vessels - b_vessels) / nullif(b_vessels, 0),
       CASE WHEN abs(s_vessels - b_vessels) / nullif(b_vessels, 0) <= {vessels_ok} THEN 'OK'
            WHEN abs(s_vessels - b_vessels) / nullif(b_vessels, 0) <= {vessels_warn} THEN 'WARN' ELSE 'FAIL' END
FROM j;
```

### B6. Geometry, cleaning and ETA labels (executed)

```python
# src/straitwatch/common/geo.py — checked against pure-Python math on PySpark 4.1.3
from pyspark.sql import functions as F

R_NM = 3440.065   # Earth radius in nautical miles

def _c(x):
    return F.col(x) if isinstance(x, str) else x

def haversine_nm(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(_c, (lat1, lon1, lat2, lon2))
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi, dlmb = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dlmb / 2) ** 2
    return F.lit(2 * R_NM) * F.asin(F.sqrt(a))

def bearing_deg(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(_c, (lat1, lon1, lat2, lon2))
    p1, p2, dl = F.radians(lat1), F.radians(lat2), F.radians(lon2 - lon1)
    x = F.sin(dl) * F.cos(p2)
    y = F.cos(p1) * F.sin(p2) - F.sin(p1) * F.cos(p2) * F.cos(dl)
    return (F.degrees(F.atan2(x, y)) + 360) % 360
```

```python
# src/straitwatch/transforms/clean_ais.py — logic executed with ANSI mode on
from pyspark.sql import functions as F

TS_RE = r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d{1,6})?)"   # trims fractional digits beyond 6 and the zone text

def clean_positions(df, pepper: str):
    """Input columns from the parser: mmsi (string), msg_type, time_utc_raw, lat_raw, lon_raw, sog_raw, cog_raw, hdg_raw."""
    return (df
      # try_to_timestamp, not to_timestamp: the latter raises on unparsable input when ANSI is on (confirmed)
      .withColumn("event_ts", F.try_to_timestamp(F.regexp_extract("time_utc_raw", TS_RE, 1)))
      .withColumn("lat", F.when(F.col("lat_raw").between(-90, 90), F.col("lat_raw")))       # 91 = not available -> NULL
      .withColumn("lon", F.when(F.col("lon_raw").between(-180, 180), F.col("lon_raw")))     # 181 = not available -> NULL
      .withColumn("sog_kn", F.when(F.col("sog_raw") < 102.3, F.col("sog_raw")))             # 102.3 = not available
      .withColumn("cog_deg", F.when(F.col("cog_raw") < 360, F.col("cog_raw")))              # 360 = not available
      .withColumn("heading_deg", F.when(F.col("hdg_raw") <= 359, F.col("hdg_raw")))         # 511 = not available
      .withColumn("mmsi_valid", F.col("mmsi").rlike(r"^[2-7]\d{8}$"))
      .withColumn("flag_mid", F.substring("mmsi", 1, 3))
      .withColumn("vessel_token", F.substring(F.sha2(F.concat_ws("|", F.lit(pepper), F.col("mmsi")), 256), 1, 16))
      .withColumn("msg_id", F.sha2(F.concat_ws("|", "mmsi", F.col("event_ts").cast("string"),
                                               F.col("lat_raw").cast("string"), F.col("lon_raw").cast("string"),
                                               "msg_type"), 256)))
```

```python
# src/straitwatch/ml/build_training_set.py — gate label executed on synthetic eastbound, westbound and non-crossing tracks;
# the feature block at the end is an untested extension of the same logic
from pyspark.sql import functions as F, Window

def add_gate_label(tr, gate_lon: float, max_gap_s: int = 20 * 60, max_horizon_min: int = 120):
    w_ord = Window.partitionBy("vessel_token").orderBy("event_ts")
    w_fwd = w_ord.rowsBetween(Window.currentRow, Window.unboundedFollowing)
    lab = (tr.withColumn("lon_prev", F.lag("lon").over(w_ord))
             .withColumn("ts_prev", F.lag("event_ts").over(w_ord))
             .withColumn("is_cross",
                 F.col("lon_prev").isNotNull()
                 & ((F.col("event_ts").cast("long") - F.col("ts_prev").cast("long")) < max_gap_s)
                 & (((F.col("lon_prev") < gate_lon) & (F.col("lon") >= gate_lon))
                    | ((F.col("lon_prev") > gate_lon) & (F.col("lon") <= gate_lon))))
             .withColumn("t_cross", F.min(F.when(F.col("is_cross"), F.col("event_ts"))).over(w_fwd))
             .withColumn("minutes_to_gate", (F.col("t_cross").cast("long") - F.col("event_ts").cast("long")) / 60.0))
    return lab.filter(F.col("minutes_to_gate").between(0, max_horizon_min))

def add_gate_features(df, gate_lon: float):
    target_brg = F.when(F.col("lon") < gate_lon, F.lit(90.0)).otherwise(F.lit(270.0))     # travel east or west to reach the gate
    return (df
      .withColumn("dist_to_gate_nm", F.abs(F.col("lon") - F.lit(gate_lon)) * 60 * F.cos(F.radians("lat")))
      .withColumn("closing_speed_kn", F.col("sog_kn") * F.cos(F.radians(F.col("cog_deg") - target_brg)))
      .withColumn("naive_eta_min", F.when(F.col("closing_speed_kn") > 1,
                                          F.col("dist_to_gate_nm") / F.col("closing_speed_kn") * 60))   # the baseline to beat
      .withColumn("direction", F.when(F.col("lon") < gate_lon, F.lit("EB")).otherwise(F.lit("WB"))))
```

### B7. Airflow master DAG (untested; Airflow 3.x — check import paths for your pinned version)

```python
# dags/straitwatch_pipeline.py
from datetime import datetime, timedelta
from airflow.sdk import DAG, TaskGroup, task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

APP = "/opt/app/src/straitwatch"
SPARK = dict(conn_id="spark_default",
             conf={"spark.cores.max": "2", "spark.executor.cores": "1", "spark.executor.memory": "1g"})
WINDOW = ["--from", "{{ data_interval_start }}", "--to", "{{ data_interval_end }}"]

with DAG(dag_id="straitwatch_pipeline", schedule="@hourly", start_date=datetime(2026, 11, 20),
         catchup=False, max_active_runs=1, tags=["straitwatch"],
         default_args={"retries": 1, "retry_delay": timedelta(minutes=2)}) as dag:

    with TaskGroup("checks") as checks:
        @task
        def streaming_heartbeat_ok():
            ...   # SELECT max(updated_at) FROM ops.pipeline_heartbeat; raise if older than 2 minutes
        @task
        def kafka_lag_ok():
            ...   # consumer-group lag below threshold, else raise
        streaming_heartbeat_ok()
        kafka_lag_ok()

    with TaskGroup("silver_batch") as silver_batch:
        SparkSubmitOperator(task_id="dedupe_compact", application=f"{APP}/batch/silver_backfill.py",
                            application_args=WINDOW, **SPARK)

    with TaskGroup("quality") as quality:
        validate = SparkSubmitOperator(task_id="gx_validate_silver", application=f"{APP}/quality/run_validation.py",
                                       application_args=WINDOW, **SPARK)
        @task.short_circuit
        def dq_gate() -> bool:
            ...   # read gold.dq_results for this run; False (skip downstream) on a blocking failure
        validate >> dq_gate()

    with TaskGroup("gold_batch") as gold_batch:
        build_hourly = SparkSubmitOperator(task_id="build_hourly", application=f"{APP}/batch/gold_batch.py",
                                           application_args=WINDOW, **SPARK)
        build_cube = SparkSubmitOperator(task_id="build_cube", application=f"{APP}/batch/cube.py", **SPARK)
        build_hourly >> build_cube

    with TaskGroup("reconcile") as reconcile:
        SparkSubmitOperator(task_id="reconcile_speed_vs_batch", application=f"{APP}/batch/reconcile.py",
                            application_args=WINDOW, **SPARK)

    with TaskGroup("serve") as serve:
        SparkSubmitOperator(task_id="refresh_thrift_catalog", application=f"{APP}/batch/register_tables.py", **SPARK)

    with TaskGroup("governance") as governance:
        @task
        def trigger_catalog_ingestion():
            ...   # call the OpenMetadata ingestion pipelines (P1) or write the lineage edges
        trigger_catalog_ingestion()

    checks >> silver_batch >> quality >> gold_batch >> reconcile >> serve >> governance
```

### B8. Debezium connector and CDC apply (untested)

`infra/connect/portops-cdc.json` — the password placeholder is replaced by `register.sh` from a Docker secret; never commit a real value.

```json
{
  "name": "portops-cdc",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "pg-ops",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "__DEBEZIUM_PASSWORD__",
    "database.dbname": "portops",
    "topic.prefix": "portops",
    "table.include.list": "public.port_calls,public.vessel_registry,public.erasure_requests",
    "publication.name": "dbz_publication",
    "publication.autocreate.mode": "filtered",
    "slot.name": "dbz_portops",
    "snapshot.mode": "initial",
    "tombstones.on.delete": "true",
    "decimal.handling.mode": "string",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false"
  }
}
```

```python
# src/straitwatch/streaming/silver_cdc.py
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

def apply_cdc(spark, batch_df, table_path: str, key: str):
    """batch_df: parsed Debezium envelopes (tombstones with a NULL value already filtered out).
    Columns: op, ts_ms, before (struct), after (struct). Drop or pseudonymise contact fields in `after` first."""
    k = F.coalesce(F.col(f"after.{key}"), F.col(f"before.{key}"))
    w = Window.partitionBy(k).orderBy(F.col("ts_ms").desc())
    latest = (batch_df.withColumn("_key", k).withColumn("rn", F.row_number().over(w))
              .filter("rn = 1")
              .select("_key", "op", F.col("ts_ms").alias("source_ts_ms"), "after.*"))
    (DeltaTable.forPath(spark, table_path).alias("t")
        .merge(latest.alias("s"), f"t.{key} = s._key")
        .whenMatchedDelete(condition="s.op = 'd'")
        .whenMatchedUpdateAll(condition="s.op <> 'd' AND s.source_ts_ms >= t.source_ts_ms")
        .whenNotMatchedInsertAll(condition="s.op <> 'd'")
        .execute())
```

### B9. MLlib training with MLflow (pipeline executed; MLflow calls untested)

```python
# src/straitwatch/ml/train_eta.py
import mlflow, mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import functions as F

NUM = ["dist_to_gate_nm", "sog_kn", "closing_speed_kn", "naive_eta_min", "hour_sin", "hour_cos"]
CAT = ["ship_type_group", "direction"]

def build_pipeline(max_depth, max_iter, step_size):
    imp = Imputer(inputCols=["length_m", "draught_m"], outputCols=["length_m_i", "draught_m_i"], strategy="median")
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_ix", handleInvalid="keep") for c in CAT]
    ohe = OneHotEncoder(inputCols=[f"{c}_ix" for c in CAT], outputCols=[f"{c}_oh" for c in CAT], handleInvalid="keep")
    asm = VectorAssembler(inputCols=NUM + ["length_m_i", "draught_m_i"] + [f"{c}_oh" for c in CAT],
                          outputCol="features", handleInvalid="keep")
    gbt = GBTRegressor(featuresCol="features", labelCol="minutes_to_gate",
                       maxDepth=max_depth, maxIter=max_iter, stepSize=step_size, seed=42)
    return Pipeline(stages=[imp, *idx, ohe, asm, gbt])

def run(train, valid, test, grid):
    """train/valid/test are TIME-ORDERED windows (never random folds: they leak the future)."""
    mlflow.set_experiment("straitwatch-eta")
    ev = {m: RegressionEvaluator(labelCol="minutes_to_gate", predictionCol="prediction", metricName=m)
          for m in ("mae", "rmse")}
    best = None
    with mlflow.start_run(run_name="gbt-grid"):
        for p in grid:                                           # manual grid scored on the validation window
            with mlflow.start_run(nested=True):
                model = build_pipeline(**p).fit(train)
                mae = ev["mae"].evaluate(model.transform(valid))
                mlflow.log_params(p)
                mlflow.log_metric("valid_mae", mae)
                if best is None or mae < best[0]:
                    best = (mae, p, model)
        _, p, model = best
        pred = model.transform(test)
        mlflow.log_metric("test_mae", ev["mae"].evaluate(pred))
        mlflow.log_metric("test_rmse", ev["rmse"].evaluate(pred))
        base = test.select(F.avg(F.abs(F.col("naive_eta_min") - F.col("minutes_to_gate")))).first()[0]
        mlflow.log_metric("baseline_test_mae", base)             # the physics baseline to beat
        mlflow.spark.log_model(model, "model", registered_model_name="straitwatch_eta")
```

Promotion: after logging, compare the new version's `test_mae` with the current `champion`; if ≤ 0.95 × champion, set alias `champion` on the new version (`MlflowClient().set_registered_model_alias("straitwatch_eta", "champion", version)`); otherwise set `challenger`. Streaming scoring loads `models:/straitwatch_eta@champion` and re-resolves the alias every 60 s.

### B10. Compose skeleton (untested — validate with `docker compose config`)

```yaml
name: straitwatch
services:
  lakehouse-init:                  # avoids uid mismatches between Spark (uid 185) and Airflow (uid 50000) on the shared volume
    profiles: [core]
    image: busybox:1.36
    command: ["sh", "-c", "mkdir -p /lakehouse/_checkpoints && chmod -R 0777 /lakehouse"]
    volumes: [lakehouse:/lakehouse]

  kafka:
    profiles: [core]
    image: apache/kafka:${KAFKA_TAG}               # pin an exact 4.3.x tag
    environment:
      CLUSTER_ID: ${KAFKA_CLUSTER_ID}
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_LISTENERS: INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:29092
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_LOG_RETENTION_HOURS: 168
      KAFKA_LOG_DIRS: /var/lib/kafka/data
    ports: ["29092:29092"]
    volumes: [kafka-data:/var/lib/kafka/data]
    mem_limit: 1g
    networks: [ingest, data]
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 > /dev/null 2>&1"]
      interval: 15s
      retries: 10

  pg-ops:
    profiles: [core]
    image: postgres:16
    command: ["postgres", "-c", "wal_level=logical", "-c", "max_wal_senders=4", "-c", "max_replication_slots=4"]
    environment: {POSTGRES_DB: portops, POSTGRES_USER: ops, POSTGRES_PASSWORD_FILE: /run/secrets/pg_ops_password}
    secrets: [pg_ops_password]
    volumes:
      - pg-ops-data:/var/lib/postgresql/data
      - ./infra/postgres/init_ops.sql:/docker-entrypoint-initdb.d/10-init.sql:ro
    ports: ["5433:5432"]
    mem_limit: 300m
    networks: [data]

  connect:
    profiles: [core]
    image: quay.io/debezium/connect:${DEBEZIUM_TAG}   # pin an exact 3.x.Final tag and verify it exists
    environment:
      BOOTSTRAP_SERVERS: kafka:9092
      GROUP_ID: connect-cluster
      CONFIG_STORAGE_TOPIC: connect_configs
      OFFSET_STORAGE_TOPIC: connect_offsets
      STATUS_STORAGE_TOPIC: connect_statuses
    ports: ["8083:8083"]
    depends_on: {kafka: {condition: service_healthy}}
    mem_limit: 1g
    networks: [ingest, data]

  spark-master:
    profiles: [core]
    image: straitwatch/spark:${SPARK_TAG}             # built from infra/spark/Dockerfile
    command: ["/opt/spark/bin/spark-class", "org.apache.spark.deploy.master.Master", "--host", "spark-master"]
    ports: ["8090:8080", "7077:7077"]
    volumes: [lakehouse:/lakehouse]
    mem_limit: 300m
    networks: [data]

  spark-worker:
    profiles: [core]
    image: straitwatch/spark:${SPARK_TAG}
    command: ["/opt/spark/bin/spark-class", "org.apache.spark.deploy.worker.Worker", "spark://spark-master:7077"]
    environment: {SPARK_WORKER_CORES: "4", SPARK_WORKER_MEMORY: "2800m"}
    ports: ["8091:8081"]
    volumes: [lakehouse:/lakehouse]
    mem_limit: 3g
    depends_on: [spark-master]
    networks: [data]

volumes: {lakehouse: {}, kafka-data: {}, pg-ops-data: {}, pg-meta-data: {}}
networks: {ingest: {}, data: {}, bi: {}}
secrets:
  pg_ops_password: {file: ./secrets/pg_ops_password}
```

### B11. Erasure and retention SQL (untested)

```sql
-- executed per subject by batch/erasure.py for each PENDING row of silver.erasure_requests (:token = vessel token)
DELETE FROM bronze.ais_raw            WHERE mmsi_token   = :token;
DELETE FROM silver.ais_position       WHERE vessel_token = :token;
DELETE FROM silver.ais_static         WHERE vessel_token = :token;
DELETE FROM silver.ais_quarantine     WHERE mmsi_token   = :token;
DELETE FROM gold.vessel_last_position WHERE vessel_token = :token;
DELETE FROM gold.anomaly_events       WHERE vessel_token = :token;
DELETE FROM gold.eta_predictions      WHERE vessel_token = :token;
DELETE FROM gold.eta_training_set     WHERE vessel_token = :token;
-- PostgreSQL (restricted role):  DELETE FROM vault.vessel_identity WHERE vessel_token = :token;

-- If deletion vectors are enabled on a table, physically rewrite the affected files first:
REORG TABLE silver.ais_position APPLY (PURGE);
-- Then remove old versions. The 0-hour retention is DEMO ONLY (needs retentionDurationCheck disabled);
-- in production respect the policy window and document it in the retention policy:
VACUUM silver.ais_position RETAIN 0 HOURS;

-- Retention (daily job; dates come from config/retention.yaml):
DELETE FROM bronze.ais_raw      WHERE ingest_date < date_sub(current_date(), 30);
DELETE FROM silver.ais_position WHERE event_date  < add_months(current_date(), -12);
```

Gold aggregate tables carry no vessel token. For small groups, dashboards apply a minimum group size (for example `HAVING vessels >= 5`) so that rare vessels cannot be singled out.

---

## Appendix C — References and verification log

### C.1 Sources consulted on 15 November 2026

- aisstream.io — documentation and API terms (WebSocket only, subscription within 3 s, bounding boxes, message-type filter): `https://aisstream.io/documentation`
- Delta Lake releases (Spark-suffixed artifacts from 4.1, supported Spark lines): `https://github.com/delta-io/delta/releases`
- Delta on S3 and multi-cluster writes: `https://delta.io/blog/2022-05-18-multi-cluster-writes-to-delta-lake-storage-in-s3/`
- Apache Spark 4.2.0 release notes: `https://spark.apache.org/releases/spark-release-4-2-0.html`
- Great Expectations changelog (Spark 4 support in 1.19; session helpers deprecated): `https://docs.greatexpectations.io/docs/changelog`
- Apache Airflow 3.2 release and Docker Compose guide: `https://airflow.apache.org/blog/airflow-3.2.0/` · `https://airflow.apache.org/howto/docker-compose/index.html`
- Apache Kafka 4.3.0 announcement: `https://kafka.apache.org/blog/2026/05/22/apache-kafka-4.3.0-release-announcement/`
- Debezium releases: `https://debezium.io/releases/`
- NiFi `ConnectWebSocket` processor documentation (NiFi 2.x components): `https://nifi.apache.org/documentation/`
- MLflow Spark MLlib integration and Model Registry: `https://mlflow.org/docs/latest/ml/traditional-ml/sparkml` · `https://mlflow.org/docs/latest/ml/model-registry/`
- Superset — Spark SQL connection: `https://superset.apache.org/docs/databases/spark-sql`
- OpenMetadata — local Docker quick start and requirements: `https://docs.open-metadata.org/latest/quick-start/local-docker-deployment` · `https://docs.open-metadata.org/latest/deployment/requirements`
- MinIO community edition status (archived 2026): `https://stormdevelopments.ca/blog/minio-s-community-edition-is-archived-what-still-runs-in-2026/`
- Open-Meteo Marine API: `https://openmeteo.substack.com/p/marine-weather-forecast-api` · `https://open-meteo.com/`
- GDPR text: `https://eur-lex.europa.eu/eli/reg/2016/679/oj` · Moroccan CNDP (Law 09-08): `https://www.cndp.ma`

### C.2 Verification log

| Item | Result | How |
|---|---|---|
| Spark 4.1.3 and Delta 4.3.1/4.4.1 pairing; suffixed artifacts | Confirmed from release notes | Web search |
| ANSI mode on by default in Spark 4.1.3 | **Confirmed** | Executed |
| `arr[0]` and `to_timestamp('')` raise under ANSI; `try_*` variants are safe | **Confirmed** | Executed |
| Exact distinct count rejected in streaming aggregations (use `approx_count_distinct`) | **Confirmed** | Executed |
| GX Core 1.25.0 on pandas and Spark 4.1.3, failing-row extraction | **Confirmed** | Executed |
| aisstream: free key, WebSocket only, 3 s subscription window | Confirmed from documentation | Web search |
| MinIO community edition archived (25 Apr 2026) | Confirmed from several reports | Web search |
| Kafka 4.3.0 (22 May 2026), Debezium 3.7 GA, MLflow 3.17.1, Airflow 3.3 line | Confirmed from release pages | Web search |
| OpenMetadata local Docker needs ≥ 6 GiB RAM and 4 vCPU | Confirmed from documentation | Web search |

**Not verified — check during the first tasks**: exact Docker tags (`apache/spark`, `apache/kafka`, Debezium Connect, NiFi, Superset); aisstream field names and `time_utc` format against the official message models; behaviour of the OpenMetadata connectors with Airflow 3; Delta `MERGE` concurrency between the streaming app and Airflow jobs on your volume; `delta.autoOptimize.*` property names for your Delta version; whether the Spark Thrift Server re-reads Delta tables registered by other applications as expected.

### C.3 Assumptions to validate in the spike (T0.2)

1. The AOI delivers ≥ 10 messages/s on average and ≥ 150 distinct MMSI in 30 minutes.
2. Position reports dominate; static messages arrive often enough to label most vessels within hours.
3. Duplicates and out-of-order messages occur often enough to make the DQ and reconciliation stories real (measure rates).
4. The API stays connected for hours without manual intervention (measure reconnections).
