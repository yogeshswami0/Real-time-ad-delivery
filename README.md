# Real-Time Ad Delivery Platform

An end-to-end, low-latency **real-time ad tech platform** featuring in-process **machine learning CTR ranking**, live **A/B experimentation**, **Kafka + Apache Flink** stream processing, **S3 raw event archiving**, **Redis low-latency reporting**, and a built-in **Live Control Center Dashboard** at `http://localhost:8080/`.

> **The core problem this project solves:**
> Every time a user opens an app or webpage, an ad server has only a few milliseconds to choose which ad out of hundreds of candidates will generate the highest expected revenue — without double-charging advertisers, blowing daily budgets, or letting analytics outages stall ad delivery. And it must **prove** with live A/B data whether the ML model actually outperforms a naive "highest bid wins" baseline.

---

## Table of Contents

- [Live Control Center Dashboard](#live-control-center-dashboard)
- [System Architecture](#system-architecture)
- [End-to-End Request & Event Flow](#end-to-end-request--event-flow)
- [Machine Learning: CTR Prediction Deep Dive](#machine-learning-ctr-prediction-deep-dive)
  - Full dataset & training guide: [`model-training/MODEL_TRAINING.md`](model-training/MODEL_TRAINING.md)
- [System Design & Component Internals](#system-design--component-internals)
- [Key Engineering Trade-offs](#key-engineering-trade-offs)
- [Data Models (Kafka, Redis, S3)](#data-models-kafka-redis-s3)
- [API Reference](#api-reference)
- [Repository Structure](#repository-structure)
- [How to Run Locally](#how-to-run-locally)
- [Benchmarks & Measured Results](#benchmarks--measured-results)
- [Configuration Reference](#configuration-reference)
- [Known Limitations & Production Roadmap](#known-limitations--production-roadmap)
- [Tech Stack](#tech-stack)

---

## Live Control Center Dashboard

Opening **`http://localhost:8080/`** launches a self-contained single-page dashboard served directly by `ad-server` (zero external CDN dependencies). It brings the entire platform into one screen for demos, debugging, and executive walkthroughs:

| Tab | What You Can See & Do |
|---|---|
| **1. Overview & Live Demo** | Live KPI cards (catalog size, ML AUC, Kafka published/failed, Flink records & duplicates dropped, today's spend), clickable 5-stage live architecture map, one-click traffic simulator (`300` / `1,000` ads + realistic clicks), 1-minute window countdown timer, and **Advance Watermark** button. |
| **2. Ad Auction & ML Lab** | Pick or randomize any user context and inspect the auction step by step: exact `SHA-256` A/B hash bucket on a `0–9,999` bar, targeting/budget filtering funnel, **Variant A vs Variant B** winner comparison, exact per-feature ML logit breakdown bars summing to `z → sigmoid(z)`, and top 10 competing ads. |
| **3. A/B Experiment & Reports** | Live Redis reports for `exp-ranking-v1` comparing Variant A (`bid × pCTR`) vs Variant B (`bid only`) — impressions, clicks, CTR lift %, RPM (`revenue / 1,000 imps`), SVG comparison charts, last 10 tumbling 1-minute windows, and a searchable 100-campaign budget & report explorer. |
| **4. ML Model Deep Dive** | Plain-English explanation of Logistic Regression and split-logit serving, holdout metrics cards (`AUC`, `Oracle AUC`, `Log Loss`, `Observed vs Predicted CTR`, `Correlation`), and diverging bar charts of the strongest positive and negative learned weights straight from `ctr_model.json`. |
| **5. Pipeline & Infra** | Live Flink job status, task counts, checkpoints, operator-level metrics (`recordsIn`, `recordsOut`, `duplicateEvents`, `malformedEvents`), live LocalStack S3 archived `.jsonl` objects list, direct link to Flink UI (`:8081`), and key design talking points. |
| **6. Manager Pitch Guide** | Built-in 2-minute executive summary, 3-minute live demo script, plain-English glossary of every ML/ad-tech/streaming term, and honest limitations & production next steps. |

---

## System Architecture

```mermaid
flowchart LR
    UI["Browser / Client\nDashboard (:8080) & AdLoadTest"] -->|"POST /ad, POST /click\nGET /report/*\nGET /api/dashboard/*"| AS["ad-server\n(Spring Boot 3.5, Java 21\nVirtual Threads, G1GC)"]

    subgraph AS_MEM["In-Process State & ML Inference"]
        CAT["CampaignCatalog\n(campaigns.json: 100 cmp / 200 ads)"]
        ML["CtrModel\n(ctr_model.json: 324 weights\nSplit-Logit Inference)"]
        EXP["ExperimentAssigner\n(SHA-256 mod 10,000 → A / B)"]
        BUD["BudgetTracker\n(UTC Daily Spend in Micros)"]
        IMP["ImpressionStore\n(Caffeine Cache, 30m TTL, 1M max)"]
    end

    AS --- AS_MEM
    AS -->|"Async JSON (lz4, acks=1)\nKey = impressionId"| K["Apache Kafka 4.3 (KRaft)\nad-impressions (4 partitions)\nad-clicks (4 partitions)"]

    K --> FJ["Apache Flink 2.2 stream-job\n(Application Mode, Parallelism 4)"]

    subgraph FLINK_PIPE["Flink DataStream Pipeline"]
        DES["AdEventDeserializer\n+ Validation + malEvents metric\nWatermarks: 5s OOO, 30s idle"]
        S3S["S3ArchiveSink\nRaw NDJSON (pre-dedup)\n20k events / 60s / checkpoint"]
        DROP["map(withoutRaw)\nStrip JSON before shuffle"]
        DED["DeduplicateById\nRocksDB + Bloom Filters\nValueState 10m TTL"]
        WIN["Tumbling Event-Time Windows\n60s window, 120s allowed lateness\n(campaign|variant & experiment|variant)"]
        RS["RedisAggregateSink\nIdempotent HSET + ZADD"]

        DES --> S3S
        DES --> DROP --> DED --> WIN --> RS
    end

    S3S -->|"At-least-once"| S3["LocalStack S3 (:4566)\ns3://ad-events-archive/raw/..."]
    RS -->|"24h TTL"| RD["Redis 7.4 (:6379)\nWindow Hashes + ZSET Index"]
    RD -->|"ZRANGEBYSCORE +\nPipelined HGETALL"| AS

    subgraph OFFLINE["Offline Pipeline (model-training/)"]
        GEN["generate_campaigns.py\n(deterministic --seed 42)"]
        TRN["train_ctr_model.py\n(500k synthetic imps,\nscikit-learn LogisticRegression)"]
    end

    GEN -.->|"writes JSON"| CAT
    TRN -.->|"exports weights JSON"| ML
```

### Module Breakdown

| Module | Purpose |
|---|---|
| [`ad-server/`](ad-server) | Spring Boot 3.5 service hosting ad selection (`POST /ad`), click attribution (`POST /click`), Redis reporting (`GET /report/*`), read-only dashboard APIs (`GET/POST /api/dashboard/*`), and the web UI (`/`). |
| [`stream-job/`](stream-job) | Apache Flink 2.2 DataStream job handling JSON validation, pre-dedup raw S3 archiving, RocksDB event deduplication, dual 1-minute event-time windowing, and idempotent Redis writes. |
| [`model-training/`](model-training) | Offline Python pipeline generating the synthetic campaign catalog, simulating 500K impressions, training a regularized logistic regression CTR model, evaluating holdout metrics, and exporting `ctr_model.json`. |
| [`bench/`](bench) | Open-loop HTTP load tester (`AdLoadTest.java`, avoids coordinated omission) and multi-threaded Kafka event throughput/correctness generator (`EventProducer.java`). |
| [`docker-compose.yml`](docker-compose.yml) | Runs the full stack locally: Kafka (KRaft), `kafka-init`, Redis, LocalStack S3, Flink JobManager + TaskManager, and `ad-server`. |

---

## End-to-End Request & Event Flow

```mermaid
sequenceDiagram
    actor User
    participant AS as ad-server
    participant K as Kafka
    participant FL as Flink Job
    participant S3 as LocalStack S3
    participant RD as Redis

    User->>AS: POST /ad {userId, deviceType, country, ageBucket, placement}
    AS->>AS: 1. SHA-256(experimentId:userId) mod 10,000 → Variant A or B
    AS->>AS: 2. Filter 200 ads by targeting & remaining daily budget
    AS->>AS: 3. Score pCTR in-process (A: bid × pCTR, B: bid only)
    AS->>AS: 4. Store impression in Caffeine (30m TTL)
    AS-->>K: Async publish impression event (costMicros = 0, key = impressionId)
    AS-->>User: 200 OK {impressionId, adId, bidCpc, predictedCtr, variant}

    User->>AS: POST /click {impressionId}
    AS->>AS: Atomically consume impression (remove from Caffeine → max 1 click)
    AS->>AS: Charge campaign budget (bidMicros) in BudgetTracker
    AS-->>K: Async publish click event (costMicros = bidMicros, key = impressionId)
    AS-->>User: 202 Accepted {eventId, cost}

    K->>FL: Consume ad-impressions + ad-clicks (4 partitions)
    FL->>S3: Archive raw unmodified NDJSON (at-least-once)
    FL->>FL: Drop raw → keyBy(eventId) → Dedup (RocksDB, 10m TTL)
    FL->>FL: 1-min event-time tumbling windows (+5s watermark, +120s lateness)
    FL->>RD: Idempotent HSET window hash + ZADD index (24h TTL)

    User->>AS: GET /report/experiment/exp-ranking-v1?minutes=60
    AS->>RD: 1× ZRANGEBYSCORE + 1× pipelined HGETALL
    RD-->>AS: Window hashes
    AS-->>User: Rolled-up totals, per-variant CTR & spend, last 10 windows
```

---

## Machine Learning: CTR Prediction Deep Dive

> **Looking for the full dataset, feature, hyperparameter, and training breakdown?**
> See the dedicated guide: **[`model-training/MODEL_TRAINING.md`](model-training/MODEL_TRAINING.md)**.
>
> **Which dataset is used?** No external dataset (no Criteo/Avazu download) — the project uses **two deterministic synthetic datasets** generated inside `model-training/`:
> 1. **`campaigns.json`** (`generate_campaigns.py --seed 42`): **100 campaigns × 2 ads = 200 ads** (`$0.22–$3.00` CPC bids, `$25–$1,000` daily budgets, total `$33,625/day`).
> 2. **`model-training/data/click_log.csv`** (`train_ctr_model.py --seed 7`, gitignored): **500,000 simulated impressions** (~2.53% clicked) generated from a hidden ground-truth logistic click model (`HiddenTruth`).

### 1. Why CTR Prediction Matters
In **Cost-Per-Click (CPC)** advertising, an advertiser only pays when a user clicks. Ranking strictly by highest bid leaves money on the table when a high-bid ad is irrelevant to the user.

- **Variant B (Baseline):** `score = bid`
- **Variant A (ML Ranking):** `score = bid × pCTR` *(expected revenue per impression, proportional to eCPM)*

**Example:**
- Ad 1 bids **$3.00** with **1.0%** predicted CTR → expected value = **$0.030** per impression.
- Ad 2 bids **$1.50** with **4.0%** predicted CTR → expected value = **$0.060** per impression (**2× more revenue!**).

You can inspect real examples like this live in **Tab 2 (Ad Auction & ML Lab)** (for example, for `u-42` on `phone / US / 25-34 / feed`, Variant A chooses `ad-037-a` while Variant B chooses `ad-022-b`).

### 2. Offline Data Generation (`model-training/`)
1. **[`generate_campaigns.py`](model-training/generate_campaigns.py)** (`--seed 42`) generates **100 campaigns × 2 ads = 200 ads** across 10 categories (`gaming`, `retail`, `finance`, `travel`, `news`, `food`, `fitness`, `education`, `entertainment`, `auto`) with bids `$0.20–$3.00`, daily budgets `$25–$1,000`, and random targeting rules. Empty targeting lists mean *"match all values"*. Output: [`campaigns.json`](ad-server/src/main/resources/data/campaigns.json).
2. **[`train_ctr_model.py`](model-training/train_ctr_model.py)** simulates **500,000 impressions** from a hidden ground-truth logistic click model (`HiddenTruth`, never exported) with realistic biases (e.g., `search` placement `+0.55`, `feed` `+0.30`, `banner` `-0.70`, `phone` `+0.25`, `desktop` `-0.35`, plus random category, ad, country, age, and interaction effects). It respects every campaign's targeting rules and saves the raw synthetic log to `model-training/data/click_log.csv` (gitignored).

### 3. Feature Engineering & Model Architecture
The model is a **regularized Logistic Regression** (`scikit-learn` `LogisticRegression(C=1.0, max_iter=2000)` with `DictVectorizer(sparse=True)`), trained on an 80/20 split (**400,000 train / 100,000 holdout test**):

- **6 Base Features** (`"<feature>=<value>"`): `device`, `country`, `age`, `placement`, `category`, `ad`
- **3 Feature Crosses** (`"<a>_x_<b>=<value_a>|<value_b>"`):
  - `category × age` (e.g., gaming ads resonate differently with `18-24` vs `55+`)
  - `category × device` (e.g., mobile vs desktop conversion patterns)
  - `placement × device` (e.g., `banner|desktop` vs `feed|phone`)

Shared vocabularies are defined in [`vocab.py`](model-training/vocab.py). Unseen values at serving time gracefully contribute `0.0` to the logit.

### 4. Mathematical Formulation
For a given `(request, ad)` pair, the linear score (**logit**) is:

$$z = b + \sum_{i} w_i x_i$$

where $b$ is the intercept (`-1.934366`) and $w_i$ are the learned one-hot weights for active features (324 total weights in [`ctr_model.json`](ad-server/src/main/resources/model/ctr_model.json)). The predicted click probability is the **sigmoid** function:

$$\text{pCTR} = \sigma(z) = \frac{1}{1 + e^{-z}}$$

### 5. Holdout Evaluation Metrics

| Metric | Value | Plain-English Meaning |
|---|---|---|
| **AUC (ROC)** | **`0.7297`** | Ranking accuracy (0.5 = random, 1.0 = perfect). Nearly reaches the theoretical ceiling of the noisy simulated data. |
| **Oracle AUC** | **`0.7334`** | Upper bound scored by a hypothetical model that knows the exact hidden `true_ctr` probabilities. |
| **Log Loss** | **`0.10932`** | Cross-entropy probability error (lower is better). |
| **Observed CTR** | **`2.532%`** | Actual click rate across the 100,000 holdout impressions. |
| **Mean Predicted CTR** | **`2.546%`** | Nearly identical to observed CTR → well-calibrated probabilities. |
| **Correlation w/ True CTR** | **`0.9751`** | Predictions track the hidden true click probabilities very tightly. |

### 6. Why Export JSON & Score In-Process in Java?
Calling a separate Python/FastAPI model server on every ad request adds network hops, serialization overhead, GC pressure, and another service to keep alive. Exporting a linear model as [`ctr_model.json`](ad-server/src/main/resources/model/ctr_model.json) lets Java serve predictions **in-process with zero RPC latency**.

To make serving even faster, [`CtrModel.java`](ad-server/src/main/java/dev/shammykr/ads/model/CtrModel.java) uses a **split-logit optimization**:
1. **At startup (`adTerms`)**: precomputes `w(category) + w(ad)` and builds two tiny per-ad lookup maps (`byAgeBucket`, `byDeviceType`) for the request-by-ad crosses.
2. **Once per request (`requestTerms`)**: computes `intercept + w(device) + w(country) + w(age) + w(placement) + w(placement×device)`.
3. **Per candidate ad (`predict`)**: performs only 2 map lookups, 3 additions, and one `Math.exp(-z)` — **zero string concatenation or allocations on the hot path**.

> **Honest Note:** The current click log is generated synthetically from a logistic `HiddenTruth`. In production, you would replace `simulate_log()` with historical logs exported from the **S3 raw archive** joined with clicks, and evaluate richer models (e.g., factorization machines, GBDTs, or deep DLRM-style models) against real human click data.

---

## System Design & Component Internals

### Ad Server (`ad-server/`)
- **Runtime Tuning:** Java 21 with virtual threads enabled (`spring.threads.virtual.enabled: true`), Tomcat `threads.max: 200`, `accept-count: 1000`, `max-keep-alive-requests: -1` (prevents TCP reconnect spikes after 100 requests), and fixed-heap G1GC (`-Xms768m -Xmx768m -XX:MaxGCPauseMillis=20`).
- **Money Representation:** Stored end-to-end as `long` **micros** (`1 USD = 1,000,000`) to eliminate floating-point rounding drift.
- **Deterministic A/B Hashing ([`ExperimentAssigner.java`](ad-server/src/main/java/dev/shammykr/ads/experiment/ExperimentAssigner.java)):** Computes `SHA-256(experimentId + ":" + userId)` and takes the unsigned 64-bit prefix modulo `10,000`. Including `experimentId` guarantees stickiness per experiment while letting new experiments reshuffle users independently.
- **Budget Tracking ([`BudgetTracker.java`](ad-server/src/main/java/dev/shammykr/ads/serving/BudgetTracker.java)):** Tracks UTC-day spend per campaign via a `volatile Day` record wrapping a `ConcurrentHashMap<String, AtomicLong>`, rolling over automatically at UTC midnight.
- **Exactly-Once Click Attribution ([`ImpressionStore.java`](ad-server/src/main/java/dev/shammykr/ads/serving/ImpressionStore.java)):** Caffeine cache (`expireAfterWrite: 30m`, `maximumSize: 1,000,000`). `consume(id)` performs an atomic `cache.asMap().remove(id)`, ensuring each impression can be clicked and charged at most once (`404` on unknown, expired, or duplicate clicks).
- **Resilient Event Publishing ([`EventPublisher.java`](ad-server/src/main/java/dev/shammykr/ads/events/EventPublisher.java)):** Sends JSON to Kafka asynchronously (`acks=1`, `compression-type=lz4`, `linger.ms=5`, `max.block.ms=1000`). Errors increment the Micrometer `ads.events.failed` counter and log a warning without stalling `/ad` or `/click`.

### Stream Processing (`stream-job/`)
- **Source & Parsing ([`AdEventDeserializer.java`](stream-job/src/main/java/dev/shammykr/ads/stream/AdEventDeserializer.java)):** Reads both `ad-impressions` and `ad-clicks` via one `KafkaSource` (`OffsetsInitializer.committedOffsets(EARLIEST)`). Validates required fields; malformed/poison-pill records increment `malformedEvents` and are dropped rather than failing the job.
- **Watermarks:** Event-time based on `event.timestamp`, with **5 s bounded out-of-orderness** and **30 s partition idleness** so a quiet partition never freezes the global watermark.
- **Pre-Dedup Raw Archive ([`S3ArchiveSink.java`](stream-job/src/main/java/dev/shammykr/ads/stream/S3ArchiveSink.java)):** Buffers raw unmodified NDJSON per topic (1 MB initial buffer) and uploads to S3 on **20,000 events**, **60 s age**, or every **checkpoint**. Uses AWS SDK v2 with lightweight `url-connection-client` (excluding Netty/Apache HTTP clients).
- **Stateful Deduplication ([`DeduplicateById.java`](stream-job/src/main/java/dev/shammykr/ads/stream/DeduplicateById.java)):** Calls `AdEvent::withoutRaw` before `keyBy(eventId)` so raw JSON isn't shuffled across the network. Stores `ValueState<Boolean>` in **RocksDB** with a **10-minute TTL** (`OnCreateAndWrite`, `NeverReturnExpired`) and **bloom filters** (`state.backend.rocksdb.use-bloom-filter: true`). Counts drops in `duplicateEvents`.
- **Dual Tumbling Windows ([`WindowAggregate.java`](stream-job/src/main/java/dev/shammykr/ads/stream/WindowAggregate.java)):** Aggregates in parallel per `(campaignId, variant)` and `(experimentId, variant)` over **60 s tumbling event-time windows** with **120 s allowed lateness**. An incremental `AggregateFunction` keeps only a 3-element `long[]` (`{impressions, clicks, spendMicros}`) per window.
- **Idempotent Redis Sink ([`RedisAggregateSink.java`](stream-job/src/main/java/dev/shammykr/ads/stream/RedisAggregateSink.java)):** Overwrites each window hash with `HSET` (instead of `HINCRBY`), indexes it in a sorted set, prunes expired entries, and applies a 24 h TTL via Jedis pipeline.
- **Fault Tolerance:** Incremental RocksDB checkpoints every **30 s** to `/flink-checkpoints`, `exponential-delay` restart strategy, and `enableObjectReuse()` enabled for lower GC overhead.

### Low-Latency Reporting (`ReportService.java`)
[`ReportService.java`](ad-server/src/main/java/dev/shammykr/ads/reporting/ReportService.java) serves `GET /report/campaign/{id}` and `GET /report/experiment/{id}` (optional `?minutes=N`) using:
1. One `ZRANGEBYSCORE` to fetch window start timestamps in range.
2. One pipelined batch of `HGETALL` calls to fetch all matching window hashes in a single network round trip.
3. Read-time rollup of totals, per-variant CTR & spend, and the 10 most recent windows.

---

## Key Engineering Trade-offs

| Decision | Why We Made It | Trade-off |
|---|---|---|
| **In-process JSON ML model** | Zero RPC latency, trivial deployment, predictable p99 (~1 ms) | Best suited for linear/small models; complex deep models need a dedicated model server or ONNX runtime. |
| **Async Kafka (`acks=1`, `max.block.ms=1000`)** | Kafka lag or broker issues never spike ad decision latency | Small risk of event loss on abrupt broker/server crash before ack. |
| **Pre-dedup S3 archive + checkpoint flush** | Preserves exact incoming traffic for audit/replay | **At-least-once**: replayed events after a crash may appear in two objects (downstream batch jobs should dedup by `eventId`). |
| **Idempotent Redis `HSET` overwrites** | Exact window totals under late events and Flink checkpoint replays | Re-emitting a window replaces the full hash; relies on Flink keeping window state during `allowedLateness` (120 s). |
| **RocksDB + bloom filters** | Keeps millions of `eventId`s off JVM heap; fast negative lookups (most IDs are new) | Uses managed memory/disk inside TaskManager (`2560m` process size, `0.5` managed fraction). |
| **Redis with persistence disabled** | Sub-ms reporting with zero disk fsync stalls | Reports rely on Flink replay from Kafka if Redis restarts. |
| **In-memory budgets & impression store** | Sub-microsecond lookups with zero external hop on `/ad` and `/click` | Single-replica state; lost on restart and not shared across multiple `ad-server` pods. |

---

## Data Models (Kafka, Redis, S3)

### Kafka Event JSON (`ad-impressions`, `ad-clicks`)
Partition key: **`impressionId`** (keeps an impression and its click on the same partition number).

```json
{
  "eventId": "3b1f5b94-...",
  "eventType": "click",
  "impressionId": "a196accf-...",
  "adId": "ad-022-b",
  "campaignId": "cmp-022",
  "experimentId": "exp-ranking-v1",
  "variant": "B",
  "timestamp": 1794101704579,
  "costMicros": 3000000
}
```
*(Impressions set `eventType: "impression"` and `costMicros: 0`.)*

### Redis Key Layout (`scope` ∈ `{campaign, experiment}`)
```text
agg:{scope}:{id}:windows          ZSET   member = windowStartMs, score = windowStartMs   (24h TTL)
agg:{scope}:{id}:{windowStartMs}  HASH   {variant}:impressions, {variant}:clicks, {variant}:spend_micros  (24h TTL)
```

### S3 Raw Archive Key Layout
```text
s3://ad-events-archive/raw/{topic}/dt=YYYY-MM-DD/hour=HH/part-{subtask}-{epochMillis}-{seq}.jsonl
```
*(Partitioned by processing wall clock of the first event in each buffer.)*

---

## API Reference

| Method & Path | Description | Status Codes |
|---|---|---|
| `GET /` | Live Control Center Dashboard UI | `200` |
| `POST /ad` | Select & rank winning ad, store impression, emit impression event | `200`, `204` (no fill), `400` |
| `POST /click` | Consume impression, charge campaign bid, emit click event | `202`, `404` (unknown/expired/duplicate) |
| `GET /report/experiment/{id}?minutes=N` | Rolled-up A/B experiment metrics + last 10 windows | `200`, `400`, `404` |
| `GET /report/campaign/{id}?minutes=N` | Rolled-up campaign metrics + last 10 windows | `200`, `400`, `404` |
| `GET /api/dashboard/overview` | Read-only catalog, live budgets, event counters, model metadata & top weights | `200` |
| `POST /api/dashboard/explain` | Dry-run auction explainer (hash bucket, funnel, logit breakdown, A vs B winners) | `200` |
| `GET /api/dashboard/flink` | Proxied live Flink job, checkpoints, and operator metrics | `200` |
| `GET /api/dashboard/archive` | Live LocalStack S3 object listing via `ListObjectsV2` | `200` |
| `GET /actuator/health`, `/actuator/metrics` | Spring Boot health & Micrometer metrics | `200` |

---

## Repository Structure

```text
realtime-ad-delivery/
├── docker-compose.yml               # Full local stack (Kafka, Flink, Redis, LocalStack, ad-server)
├── start-demo.bat                   # Windows 1-click launcher (starts WSL2 Docker, opens dashboard, keeps alive)
├── pom.xml                          # Maven aggregator POM
├── ad-server/
│   ├── Dockerfile                   # Multi-stage Maven build → Temurin 21 JRE (G1GC tuned)
│   └── src/main/
│       ├── java/dev/shammykr/ads/
│       │   ├── AdServerApplication.java
│       │   ├── AdServerProperties.java
│       │   ├── catalog/CampaignCatalog.java
│       │   ├── events/{AdEvent,EventPublisher}.java
│       │   ├── experiment/ExperimentAssigner.java
│       │   ├── model/CtrModel.java
│       │   ├── reporting/{ReportController,ReportService}.java
│       │   ├── serving/{AdSelector,BudgetTracker,ImpressionStore}.java
│       │   └── web/{AdController,DashboardController}.java
│       └── resources/
│           ├── application.yml
│           ├── data/campaigns.json  # 100 campaigns / 200 ads
│           ├── model/ctr_model.json # Exported logistic regression weights (324)
│           └── static/index.html    # Built-in Control Center Dashboard
├── stream-job/
│   ├── Dockerfile                   # Shaded jar → Flink 2.2.1 application mode
│   └── src/main/java/dev/shammykr/ads/stream/
│       ├── AdEvent.java
│       ├── AdEventDeserializer.java
│       ├── AdEventsJob.java
│       ├── DeduplicateById.java
│       ├── RedisAggregateSink.java
│       ├── S3ArchiveSink.java
│       └── WindowAggregate.java
├── model-training/
│   ├── MODEL_TRAINING.md            # Complete dataset, feature, hyperparameter & training guide
│   ├── vocab.py
│   ├── generate_campaigns.py
│   ├── train_ctr_model.py
│   └── requirements.txt
└── bench/
    ├── pom.xml
    ├── AdLoadTest.java              # Open-loop ad decision latency benchmark
    └── EventProducer.java           # High-throughput Kafka + Flink dedup benchmark
```

---

## How to Run Locally

### Prerequisites
- Docker with Compose plugin (~8 GB RAM recommended for the stack).
- Optional (for retraining or running benchmarks outside Docker): JDK 21, Maven 3.9, Python 3.11.
- *Windows tip:* If Docker Desktop isn't installed, you can install Docker Engine inside WSL2 (`Ubuntu-24.04` with systemd) and run Compose from `/mnt/<drive>/...`. WSL2 forwards ports `8080` and `8081` to Windows `localhost` automatically.

### 1. Start the Full Stack

#### Option A — Standard Docker Compose (Linux / macOS / Docker Desktop)
```sh
docker compose up -d --build
docker compose ps
```

#### Option B — Windows 1-Click Launcher (WSL2 Docker Engine, no Docker Desktop)
Double-click **[`start-demo.bat`](start-demo.bat)** in the project root folder. It will:
1. Start the Docker Compose stack inside WSL2 (`Ubuntu-24.04`).
2. Wait until `http://localhost:8080/actuator/health` reports `UP`.
3. Automatically open the live dashboard (`http://localhost:8080/`) in your browser.
4. Keep the window open so WSL2 stays awake until you press `Ctrl+C` or close it.

#### Option C — Manual Windows PowerShell (WSL2 Docker Engine)
Run these two commands and **keep the PowerShell window open** so WSL2 doesn't auto-stop the containers when idle:
```powershell
# 1. Start containers and keep this terminal window open so WSL2 stays running
wsl -d Ubuntu-24.04 -u root -- docker compose -f /mnt/d/tmp/project/realtime-ad-delivery/docker-compose.yml up -d
wsl -d Ubuntu-24.04 -u root -- sleep infinity
```
*(Update the `/mnt/d/...` path if you cloned the repository to a different drive or folder.)*

Open:
- **Control Center Dashboard:** http://localhost:8080/
- **Apache Flink Web UI:** http://localhost:8081/

### 2. Try the APIs Directly
```sh
# Serve an ad
curl -s -XPOST localhost:8080/ad -H 'content-type: application/json' \
  -d '{"userId":"u-42","deviceType":"phone","country":"US","ageBucket":"25-34","placement":"feed"}'

# Record a click using the returned impressionId
curl -s -XPOST localhost:8080/click -H 'content-type: application/json' \
  -d '{"impressionId":"<IMPRESSION_ID>"}'

# Query reports (appear once the 1-minute event-time window closes + 5s watermark lag)
curl -s localhost:8080/report/experiment/exp-ranking-v1 | jq
curl -s 'localhost:8080/report/campaign/cmp-037?minutes=30' | jq

# Inspect raw NDJSON archive in LocalStack S3
docker compose exec localstack awslocal s3 ls s3://ad-events-archive/raw/ --recursive | head
```

### 3. Retrain the CTR Model or Regenerate Campaigns
Both scripts write directly into `ad-server/src/main/resources/`:
```sh
cd model-training
python3.11 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python generate_campaigns.py    # deterministic (--seed 42)
.venv/bin/python train_ctr_model.py       # simulates 500k rows, prints holdout metrics, exports ctr_model.json
cd .. && docker compose up -d --build ad-server
```

### 4. Run Benchmarks
```sh
mvn -q -f bench/pom.xml package

# Open-loop ad latency test: 2,000 req/s for 60s (10s warm-up)
java -cp bench/target/bench.jar AdLoadTest --rate 2000 --duration 60

# Kafka + Flink ingestion & dedup correctness test (12M events, 5% clicks, 1% dupes)
java -cp bench/target/bench.jar EventProducer --events 12000000
```

### 5. Stop & Clean Up
```sh
docker compose down -v
```

---

## Benchmarks & Measured Results

Measured on an Apple M5 MacBook (10 cores, 16 GB RAM, Docker Desktop VM with 7.75 GB RAM, Flink parallelism 4, single Kafka broker with 4 partitions/topic):

| Measurement | Target | Measured |
|---|---|---|
| Ad decision rate | 2,000 req/s for 60 s | **2,000 req/s** achieved (120,000 reqs, 0 errors, 100% filled) |
| Ad decision latency (p99) | < 15 ms | **1.18 ms** (median of 3 runs; range 1.15–2.54 ms) |
| Ad decision latency (p50 / p90 / p99.9 / max) | — | **0.47 / 0.60 / 5.48 / 21.5 ms** |
| Flink sustained ingestion | ~50K events/s | **89.7K–107.3K events/s** (2 runs of 12M events) |
| Kafka event producer (`bench`) | — | **176K–298K events/s** |
| Ingestion & dedup accuracy | Exact match | e.g., **11,287,352** impressions + **593,967** clicks out of **12,000,003** events (**118,684** duplicates dropped) |
| Reporting API latency (warm, 250 calls) | low | Experiment: **p50 1.7 ms / p99 3.7 ms**; Campaign: **p50 1.4 ms / p99 2.6 ms** |

Sample A/B output from the latency test (`exp-ranking-v1` over 3 minutes):

| Variant | Ranking Strategy | Impressions | Clicks | CTR | Spend |
|---|---|---|---|---|---|
| **A** | `bid × pCTR` | 149,288 | 6,824 | **4.57%** | $15,560 |
| **B** | `bid` only | 148,962 | 2,122 | **1.42%** | $6,111 |

*(Simulated users in `AdLoadTest` click at the model's `predictedCtr`, so this validates the end-to-end A/B pipeline rather than independently proving model lift on real users.)*

---

## Configuration Reference

### `ad-server` (`application.yml` & environment variables)
- `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9094`, `kafka:9092` in Compose)
- `REDIS_HOST` / `REDIS_PORT` (default `localhost:6379`)
- `FLINK_URL` (default `http://localhost:8081`, `http://jobmanager:8081` in Compose) — powers `/api/dashboard/flink`
- `S3_ENDPOINT` / `S3_BUCKET` (default `http://localhost:4566` / `ad-events-archive`) — powers `/api/dashboard/archive`
- `ads.impression-ttl` (`30m`), `ads.impression-cache-size` (`1000000`)
- `ads.experiment.id` (`exp-ranking-v1`), `ads.experiment.variant-b-percent` (`50`)

### `stream-job` (environment variables read by `AdEventsJob`)
- `KAFKA_BOOTSTRAP_SERVERS`, `IMPRESSIONS_TOPIC`, `CLICKS_TOPIC`, `CONSUMER_GROUP`
- `DEDUP_TTL_MINUTES` (`10`), `WINDOW_SECONDS` (`60`), `ALLOWED_LATENESS_SECONDS` (`120`)
- `MAX_OUT_OF_ORDER_MILLIS` (`5000`), `IDLE_PARTITION_SECONDS` (`30`), `CHECKPOINT_INTERVAL_MILLIS` (`30000`)
- `S3_ENDPOINT`, `AWS_REGION`, `S3_BUCKET`, `ARCHIVE_MAX_EVENTS` (`20000`), `ARCHIVE_MAX_AGE_MILLIS` (`60000`)
- `REDIS_HOST`, `REDIS_PORT`, `REDIS_TTL_HOURS` (`24`)

---

## Known Limitations & Production Roadmap

1. **Single-node serving state:** `BudgetTracker` and `ImpressionStore` live in JVM memory (lost on restart, not shared across replicas). *Next step:* distributed Redis/aerospike counters with impression-time budget pacing/reservations.
2. **Soft budget overshoot:** CPC campaigns charge on click rather than impression, so concurrent impressions can slightly exceed a daily cap before clicks arrive.
3. **Window size coupling:** `AdEventsJob` allows configuring `WINDOW_SECONDS`, while `ReportService.WINDOW` is hardcoded to `1 minute`.
4. **S3 archive partitioning & sink client:** `S3ArchiveSink` partitions by processing wall clock (`firstEventWallClock`) rather than `event.timestamp` and performs synchronous `putObject` calls. *Next step:* event-time partitioning, Parquet format, and async/multi-part uploads.
5. **Redis sink connection handling:** `RedisAggregateSink` holds one raw `Jedis` instance per writer (no pooling/reconnect) and calls `sync()` per emission.
6. **Synthetic data & no automated tests:** There are currently no JUnit/Testcontainers unit or integration tests in the repo; verification relies on live smoke tests and `bench/`.
7. **LocalStack pinned to `4.14.0`:** Last release that runs locally without a LocalStack account token.

---

## Tech Stack

- **Serving & Dashboard:** Java 21, Spring Boot 3.5.16, Spring Kafka, Spring Data Redis (Lettuce), Caffeine, Micrometer, self-contained HTML/CSS/JS/SVG dashboard
- **Streaming & Storage:** Apache Kafka 4.3.2 (KRaft), Apache Flink 2.2.1 DataStream API, RocksDB state backend (bloom filters, incremental checkpoints), Jedis 8.0.2, AWS SDK v2 2.57.11, Redis 7.4, LocalStack 4.14.0 (S3)
- **ML & Offline Tooling:** Python 3.11, scikit-learn 1.9.1, NumPy 2.4.6
- **Build & Runtime:** Maven 3.9, Docker & Docker Compose
