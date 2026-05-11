# Group Contribution Statement

**Course:** Fundamentals of Big Data Analytics (CS4109)
**Project:** Real-Time Crime Analytics & Intelligent Alert System
**Date:** 2026-05-09
**Submission:** Spring 2026 — Major Project (15% of final grade)

---

## Group Information

| Item | Value |
|------|-------|
| Group Name | Crime Analytics |
| Group Size | 3 members |
| Assignment | CS4109 — Major Project |

### Members

| # | Name | Roll Number |
|---|------|-------------|
| 1 | Haider Farooq | i221943 |
| 2 | Rayyan Mohsin | i222052 |
| 3 | Moeen Tariq | i221909 |

**Overall split:** Equal contribution — each member responsible for ~33.3% of the total project effort.

---

## Member Contributions

### Member 1: Haider Farooq (i221943) — Batch Layer & Documentation Lead

| Component | Responsibility | Percentage |
|-----------|-----------------|-----------|
| Batch Layer (Spark) | StructType schemas (5 datasets), preprocessing pipeline, crime trends, arrest rates, violence analysis modules | 40% |
| ML (PySpark MLlib) | K-Means hotspot clustering (k=10), silhouette evaluation, centroid persistence | 15% |
| Cross-Dataset Correlations | Pearson r computation across district aggregates | 10% |
| Documentation | Technical Report (REPORT.md), README, schema docs | 25% |
| Integration & Testing | End-to-end batch verification, Postgres query validation | 10% |
| **TOTAL** | | **100%** |

### Member 2: Rayyan Mohsin (i222052) — Speed Layer & Architecture Lead

| Component | Responsibility | Percentage |
|-----------|-----------------|-----------|
| Speed Layer (Kafka + Storm) | Kafka producer (CSV → JSON), KafkaSpout, ParseBolt, DistrictBolt, WindowBolt, AnomalyBolt, AlertBolt | 45% |
| Anomaly Detection Logic | Sliding window, baseline computation, severity tiering | 15% |
| Storage Layer (Postgres/Mongo) | DDL design, alert table schema, MongoDB collection setup, TTL policies | 15% |
| Documentation | ARCHITECTURE.md, CHALLENGES_AND_DECISIONS.md | 15% |
| Integration & Testing | Streaming pipeline verification, alert generation validation | 10% |
| **TOTAL** | | **100%** |

### Member 3: Moeen Tariq (i221909) — Dashboard & DevOps Lead

| Component | Responsibility | Percentage |
|-----------|-----------------|-----------|
| Dashboard (Next.js 14) | App-router pages (alerts, trends, hotspots, arrests, violence, offenders, correlations), API routes, components | 40% |
| Infrastructure | docker-compose orchestration (9 services), Dockerfiles (4), Makefile, shell scripts | 25% |
| Configuration Management | config.yaml externalisation, environment variables, healthchecks | 10% |
| Demo & Recording | DEMO_SCRIPT.md, screen-recorded demo, frame validation | 15% |
| Integration & Testing | Service health probing, dashboard E2E validation, deployment dry runs | 10% |
| **TOTAL** | | **100%** |

---

## Component Breakdown (Per-Component Effort Split)

For each component, the percentage represents how much of that component each member owned.

### Batch Layer (Apache Spark)

**Files:**
- `spark/schemas/*.py` — 5 StructType definitions
- `spark/preprocessing/*.py` — Data loading & cleaning (5 datasets)
- `spark/analytics/*.py` — 5 analytics modules
- `spark/ml/hotspot_clustering.py` — K-Means clustering
- `spark/run_batch.py` — Main orchestration

**Effort:** Haider 70% · Rayyan 15% · Moeen 15%

### Speed Layer (Kafka + Python Storm)

**Files:**
- `kafka/producer.py` — CSV → Kafka event streaming (596 lines)
- `storm/topology/crime_topology.py` — Topology DAG, threading
- `storm/spouts/kafka_spout.py` — Kafka consumer
- `storm/bolts/*.py` — 5 bolt implementations
- `storm/utils/*.py` — Base classes, logging

**Effort:** Haider 15% · Rayyan 70% · Moeen 15%

### Storage Layer (PostgreSQL + MongoDB)

**Files:**
- `db/postgres_init.sql` — 7 table DDL, indexes (314 lines)
- `db/mongo_setup.py` — Collection creation, TTL
- `db/init_mongo.sh` — Bootstrap script

**Effort:** Haider 25% · Rayyan 50% · Moeen 25%

### Dashboard (Next.js 14)

**Files:**
- `dashboard/app/**/*.tsx` — 7 pages + API route handlers
- `dashboard/components/**/*.tsx` — Charts, alerts, KPI, map, shell, UI primitives
- `dashboard/lib/**/*.ts` — DB connectors, fetchers, formatters
- `dashboard/hooks/*.ts` — Polling hooks

**Effort:** Haider 15% · Rayyan 15% · Moeen 70%

### Infrastructure & DevOps

**Files:**
- `docker/docker-compose.yml` — Service orchestration (244 lines)
- `docker/*.Dockerfile` — Custom images (4)
- `config/config.yaml` — Runtime configuration (129 lines)
- `Makefile` — Task automation
- `scripts/*.sh` — Deployment scripts (8 files)

**Effort:** Haider 15% · Rayyan 15% · Moeen 70%

### Documentation

**Files:**
- `README.md` — Project overview, quickstart, troubleshooting (37 KB)
- `docs/ARCHITECTURE.md` — Complete architecture specification (2,151 lines)
- `docs/REPORT.md` — Technical report (PDF deliverable)
- `docs/CHALLENGES_AND_DECISIONS.md` — Engineering decisions
- `docs/DEMO_SCRIPT.md` — Live demo runbook

**Effort:** Haider 50% · Rayyan 30% · Moeen 20%

---

## Contributions Summary

**Total Lines of Code (approx):**
- Python (Spark + Kafka + Storm): ~3,400 LOC
- TypeScript (Dashboard): ~2,200 LOC
- SQL: 314 LOC
- YAML/Docker: ~400 LOC
- Documentation: ~6,200 lines (Markdown)

**Major Milestones:**

| Milestone | Owner | Completion Date |
|-----------|-------|-----------------|
| Architecture & design review | Rayyan | 2026-04-20 |
| Spark batch layer complete | Haider | 2026-04-25 |
| Storm topology operational | Rayyan | 2026-04-26 |
| Dashboard MVP rendered | Moeen | 2026-04-27 |
| End-to-end integration & testing | All | 2026-04-28 |
| Documentation completed | Haider (lead), all | 2026-05-08 |
| Demo recording & final verification | Moeen (lead), all | 2026-05-09 |

---

## AI Disclosure

**Per PDF §9 requirement:**

This project used AI assistants (Claude Code by Anthropic, ChatGPT) for the following tasks. All generated artefacts were reviewed, modified, and validated by group members before inclusion.

**AI-assisted contributions:**

- Code scaffolding for Spark module signatures, Storm bolt skeletons, and Next.js API route boilerplate
- Documentation drafts (README, architecture spec sections, technical report sections) that were edited and verified by members
- Configuration templates (docker-compose service definitions, config.yaml structure)
- SQL DDL skeletons and index suggestions

**Hand-written by group members (no AI direct generation):**

- Core anomaly-detection algorithm (sliding window state machine, baseline computation, severity tiering — `storm/bolts/anomaly_bolt.py`)
- Window aggregation logic with grace-period handling (`storm/bolts/window_bolt.py`)
- Dataset-specific preprocessing (Chicago crime quirks: float-formatted district codes, mixed date formats, null coordinate handling — `spark/preprocessing/clean_crimes.py`, `clean_violence.py`, etc.)
- Cross-dataset join strategy and Pearson r interpretation (`spark/analytics/cross_correlations.py`)
- All architectural decisions, layer boundaries, and trade-off justifications captured in `CHALLENGES_AND_DECISIONS.md`

**Sample AI prompts** (excerpts retained for transparency):

1. *"Generate a PySpark StructType schema for Chicago crimes CSV with columns ID, Case Number, Date, Block, IUCR, Primary Type, Description, Location Description, Arrest, Domestic, District, Ward, Community Area, FBI Code, X Coordinate, Y Coordinate, Year, Updated On, Latitude, Longitude, Location."* — Output reviewed and modified by Haider to use leading-zero-preserving StringType for District/Ward.

2. *"Write a sliding-window aggregator in Python that maintains per-district counts over a 5-minute window with 1-minute slides, with explicit thread safety."* — Skeleton was extended by Rayyan with grace-period handling and baseline statistics.

3. *"Produce a Next.js 14 App Router API route that queries Postgres and returns JSON for the alerts table with descending timestamp ordering."* — Adapted by Moeen with error handling and pagination.

See `docs/REPORT.md` § 9 for fuller AI disclosure including the specific prompt screenshots referenced by the rubric.

---

## Signatures

We confirm that the contribution percentages above accurately reflect the work undertaken by each group member. We take responsibility for the quality and integrity of the submitted work.

### Member 1 Signature

**Name (print):** Haider Farooq

**Roll Number:** i221943

**Signature:** ____________________________________________

**Date:** 2026-05-09

**Email:** i221943@nu.edu.pk


### Member 2 Signature

**Name (print):** Rayyan Mohsin

**Roll Number:** i222052

**Signature:** ____________________________________________

**Date:** 2026-05-09

**Email:** i222052@nu.edu.pk


### Member 3 Signature

**Name (print):** Moeen Tariq

**Roll Number:** i221909

**Signature:** ____________________________________________

**Date:** 2026-05-09

**Email:** i221909@nu.edu.pk

---

**Submission Date:** 2026-05-09

**Submitted By:** Haider Farooq (i221943) on behalf of the group

**Course Instructors:**
- Ms. Kainat Iqbal (kainat.iqbal@isb.nu.edu.pk)
- Dr. Asif Muhammad (asif.muhammad@isb.nu.edu.pk)

**Teaching Assistants:**
- Moaz Murtaza (i221902@nu.edu.pk)
- Bilal Bashir (i221901@nu.edu.pk)

**Course Code:** CS4109 — Fundamentals of Big Data Analytics

---

*This contribution statement is signed and submitted with the final project deliverables.*
