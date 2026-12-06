# SF Shelter & Outreach Mapper — Databricks Backend & Agent Build Guide (`README.md`)

> **Hackathon Track:** Memory & Senses (`Sapiens Hackathon — 529 Labs × Entrepreneurs First`)
> **Core Thesis:** Augment human civic perception and outreach memory without replacing human judgment. Real-world field observations (Percia vision triggers + street outreach logs) and San Francisco 2026 Point-in-Time (PIT) / HSH shelter capacity data flow into a **Databricks Medallion Lakehouse**, which tracks longitudinal progress and generates human-reviewed intervention recommendations via **AI/BI Genie** and `ai_query()`.

**Jump to:** [Features](#features-at-a-glance) · [Architecture](#1-system-architecture--dual-mode-operation) · [Quickstart](#4-quickstart-instructions) · [Percia → Databricks ingestion](#5-percia--databricks-ingestion--real-time-street-analytics) · [Guardrails](#6-human-in-the-loop-guardrails-eudaimonic-principle)

---

![SF Shelter & Outreach Mapper: San Francisco map of shelters, navigation centers and outreach zones with filters, a Percia live camera panel in Field Notes, and the 6th & Howard Outreach Corridor site details](docs/screenshot.png)

<sub>The mapper with a live Percia camera (iPhone) in Field Notes and the 6th &amp; Howard outreach corridor selected. Captured before the Databricks restyle; the current page uses the colors and type in <code>docs/DESIGN.md</code>.</sub>

## Features at a glance

| | Feature | What it does | Where |
|---|---|---|---|
| 🗺️ | **Outreach mapper** | Map of 14 SF shelters, navigation centers, drop-ins and outreach zones with time, type and bed-status filters; site details; Stats and Field Notes tabs | `frontend/sf_shelter_outreach_mapper.html` (served at `/`) |
| 📈 | **People on the Street** | How many people Percia cameras saw on the street: today's estimate, 7-day trend, ranking by neighborhood and hour-of-day profile, refreshed every minute | Stats tab · `GET /api/street-stats` |
| 📷 | **Percia live vision** | Watches on camera streams flag situations (e.g. "people sleeping in a doorway"); signed webhooks raise worker alerts; live WebRTC camera view with snapshot fallback | `/api/webhooks/percia` · `/api/percia/cameras/*` |
| 🔄 | **Three ways to ingest** | Real-time webhook, catch-up and backfill from Percia's event feed (on demand or timed), and an Auto Loader streaming job for high volume. Every path is deduplicated on Percia's event id | §5 · `/api/percia/sync` · `databricks/bundle` |
| 🧱 | **Databricks lakehouse** | Unity Catalog Bronze/Silver/Gold Delta tables, a landing volume, daily and hourly Gold views; parameterized SQL and idempotent `MERGE` writes | `databricks/setup.sql` |
| 🚨 | **Alerts & dashboard** | SQL alerts for a spike in people seen at once in a neighborhood and for stale ingestion; an AI/BI dashboard of street presence. Both deploy with one `databricks bundle deploy` | `databricks/bundle/` |
| 💬 | **Ask Genie** | Natural-language questions over the governed tables via AI/BI Genie, showing the SQL it ran | Header button · `POST /api/genie/ask` |
| 🤝 | **Consent-first field capture** | A worker asks first; needs, approximate location and an optional photo are recorded only with consent; photos never stored; consent can be withdrawn at any time | Field Notes tab · `DELETE /api/observations/{id}` |
| ✨ | **Gemini needs triage** | Turns a consented capture into a need category, urgency, aid to bring, and a question to ask the person, with a rule-based fallback | `backend/services/gemini_service.py` |
| ✅ | **Human-approved AI proposals** | `ai_query()` drafts interventions that stay `PENDING_REVIEW` until a navigator approves them; no invented numbers | `/api/solutions/generate` · `/api/interventions/{id}/approve` |
| 🛡️ | **Privacy by design** | Street counts are anonymous: no images, identities or descriptions. Webhooks are HMAC-verified; a page key gates data and camera routes; personal content never reaches logs | §6 |
| 🧪 | **Dual mode & offline tests** | Live services where credentials exist, full in-memory simulation otherwise; 49 tests run offline with fake Percia and Databricks endpoints | `backend/tests` |
| 🎬 | **Replay demos** | Two animated walkthroughs: the consent-first capture flow, and Percia → anonymous street counts (pure HTML/CSS) | `frontend/demo.html` · `frontend/demo_street_counts.html` |
| 🎨 | **Databricks visual language** | DM Sans / DM Mono, navy-ink neutrals, red primary actions, square geometry, from the Databricks DESIGN.md | `docs/DESIGN.md` |
| 🤖 | **Claude Code skills** | Project guides for Databricks (Lakehouse, Lakeflow, Unity Catalog, Genie, Lakebase, Agent Bricks/MLflow/Apps) and Percia (streams, detection, webhooks, polling) | `.claude/skills/` |

### How a street sighting flows

1. A **Percia watch** sees its goal met on a camera and sends a signed `goal.met` webhook.
2. The backend raises an **alert** for an outreach worker to go and ask, and keeps an **anonymous head count**: from the event's count or typed outputs, a number in the text, or 1. It never keeps the description.
3. The count lands in **`bronze_percia_sightings`** in seconds (SQL `MERGE`), or via the volume and **Auto Loader** job. The feed catch-up fills any gaps.
4. **Gold views** roll it up by day, hour and neighborhood for the **mapper card**, the **AI/BI dashboard**, **SQL alerts** and **Genie**.
5. The headline number is the **biggest group seen at once**, a lower bound and not a census, because one person can be seen many times.

---

## 1. System Architecture & Dual-Mode Operation

The backend runs in **Dual Mode** (`LIVE_API` vs. `SIMULATION`). Live mode uses Databricks SQL Warehouse and, when configured, Genie; simulation mode keeps observations and KPI updates in memory for local demos.

```mermaid
flowchart LR
    subgraph Inputs["Field and planning inputs"]
        P["Percia webhook<br/>event, watch rule, telemetry"]
        PF["Percia event feed<br/>GET /api/events"]
        S["SF shelter / PIT baseline<br/>seeded by databricks/setup.sql"]
    end

    subgraph Backend["FastAPI backend"]
        API["API routes<br/>webhook · KPIs · solutions<br/>approval · Genie · street stats"]
        SYNC["Feed catch-up<br/>POST /api/percia/sync<br/>or timed poll"]
        G["Gemini service<br/>field-note synthesis"]
        DB["Databricks service<br/>mode-aware data access"]
        MODE{"Configured mode"}
        SIM["Simulation<br/>in-memory observations and KPIs"]
    end

    subgraph Databricks["Databricks — LIVE_API"]
        SQL["SQL Statement Execution API"]
        GENIE["AI/BI Genie Conversation API"]
        subgraph UC["Unity Catalog: sapiens_sf.homelessness"]
            BRONZE[("Bronze<br/>field observations")]
            SIGHT[("Bronze<br/>percia sightings<br/>anonymous counts")]
            VOL[("Volume<br/>percia_landing")]
            GOLDV[("Gold views<br/>street presence<br/>daily · hourly")]
            SILVER[("Silver<br/>shelter sites and capacity")]
            GOLD[("Gold<br/>intervention KPIs and review status")]
        end
        AI["ai_query()<br/>solution generation"]
        JOB["Auto Loader job<br/>file arrival trigger"]
        WATCH["SQL alerts +<br/>AI/BI dashboard"]
    end

    subgraph Prototype["Browser page — frontend/"]
        UI["HTML mapper<br/>map data is client-side"]
        WEBG["Gemini API<br/>Canvas runtime, offline fallback only"]
        UI -.->|"only when backend unreachable"| WEBG
    end

    P -->|"POST /api/webhooks/percia"| API
    PF -->|"missed or past events"| SYNC --> DB
    UI -->|"field capture · alerts · cameras · Genie"| API
    API --> G -->|"structured note"| API
    API --> DB
    S -. "seeded tables" .-> SILVER
    S -. "seeded KPIs" .-> GOLD
    DB --> MODE
    MODE -->|"SIMULATION"| SIM
    MODE -->|"LIVE_API"| SQL
    SQL -->|"insert observation"| BRONZE
    SQL -->|"MERGE sightings<br/>(sql mode)"| SIGHT
    DB -->|"Files API<br/>(volume mode)"| VOL --> JOB -->|"MERGE"| SIGHT
    SIGHT --> GOLDV --> WATCH
    GOLDV --> GENIE
    SQL -->|"read / approve KPIs"| GOLD
    SQL -->|"write proposal"| AI --> GOLD
    DB <-->|"natural-language questions"| GENIE
    classDef external fill:#DBEAFE,stroke:#2563EB,stroke-width:2px,color:#172554
    classDef service fill:#DCFCE7,stroke:#16A34A,stroke-width:2px,color:#14532D
    classDef databricks fill:#FFEDD5,stroke:#EA580C,stroke-width:2px,color:#7C2D12
    classDef bronze fill:#FEF3C7,stroke:#D97706,stroke-width:2px,color:#78350F
    classDef silver fill:#E2E8F0,stroke:#64748B,stroke-width:2px,color:#1E293B
    classDef gold fill:#FEF08A,stroke:#CA8A04,stroke-width:2px,color:#713F12
    classDef sim fill:#F3E8FF,stroke:#9333EA,stroke-width:2px,color:#581C87
    classDef prototype fill:#EDE9FE,stroke:#7C3AED,stroke-width:2px,color:#4C1D95
    style Inputs fill:#EFF6FF,stroke:#3B82F6,stroke-width:2px,color:#1E3A8A
    style Backend fill:#F0FDF4,stroke:#22C55E,stroke-width:2px,color:#14532D
    style Databricks fill:#FFF7ED,stroke:#F97316,stroke-width:2px,color:#7C2D12
    style UC fill:#FFFBEB,stroke:#EAB308,stroke-width:2px,color:#713F12
    style Prototype fill:#F5F3FF,stroke:#8B5CF6,stroke-width:2px,color:#4C1D95
    class P,PF,S external
    class API,G,DB,SYNC service
    class SQL,GENIE,AI,WEBG,JOB,WATCH databricks
    class UI prototype
    class BRONZE,SIGHT,VOL bronze
    class SILVER silver
    class GOLD,GOLDV gold
    class SIM,MODE sim
```

**Integration boundary:** `frontend/sf_shelter_outreach_mapper.html` is served by the backend at `/`. Consent-first field capture, consent withdrawal, Percia alerts, the live-camera viewer and the **Ask Genie** modal call the FastAPI backend. The map pins, district stats and the "Simulate Percia Watch Trigger" demo notes are client-side data and are **not** persisted (the UI says so). The Stats tab's **People on the Street** card reads anonymous Percia counts from Databricks via `/api/street-stats`. When the page is opened without a backend, Genie falls back to Gemini over the page's own data and labels the answer as such; it never shows SQL that was not executed.

---

## 2. Grounded San Francisco 2026 Baseline Metrics

The seed data in `databricks/setup.sql` reflects key structural trends from San Francisco's 2026 Point-in-Time (PIT) Count and HSH capacity reports:
* **Overall Progress vs. Family Spike:** Total homelessness declined ~4% to **7,973 individuals** (3,400 unsheltered, a 22% drop since 2024), while **homeless family households rose 15%** (1,474 individuals, including 773 children, with ~670 family members waiting on the shelter waitlist).
* **Shelter Capacity Reallocation:** High-occupancy general adult shelters such as **711 Post** (280 beds, ~93% occupied) and **Embarcadero SAFE Navigation Center** (200 beds, ~98% occupied) face planned closures, while the city expands treatment, recovery, and stabilization beds (+424 beds).
* **Veteran & Youth Outreach:** Veteran homelessness dropped 44% to 327 individuals, though **64% remain unsheltered**; unaccompanied youth (<25) account for 441 individuals.
* **Key SoMa & Civic Resources Seeded:**
  * **SoMa RISE Center** (`1076 Howard St`) — Drop-In / Sobriety & Stabilization
  * **Episcopal Community Services (ECS) Sanctuary / Navigation** (`123 10th St`) — Shelter & Coordinated Entry
  * **Swords to Plowshares** (`1060 Howard St`) — Veteran Drop-In & Housing Support
  * **3rd & 5th St SoMa Corridor** (`37.7812, -122.3998`) — Street Outreach & SFHOT (`(628) 652-8000` / SF311)

---

## 3. Repository Structure

```text
sf-shelter-databricks/
├── README.md
├── .env.example                   # template for backend/.env
├── run_server.bat                 # Windows launcher (run_server.bat reload)
├── .claude/skills/                # Claude Code skills: databricks/ and percia/ platform guides for this repo
├── databricks/
│   ├── setup.sql                  # Unity Catalog Bronze/Silver/Gold DDL, landing volume, views + 2026 SF seed data
│   └── bundle/                    # Databricks bundle: Auto Loader ingest job, SQL alerts, AI/BI dashboard
│       ├── databricks.yml
│       ├── resources/             # *.job.yml, *.alerts.yml, *.dashboard.yml
│       └── src/                   # ingest_percia_landing.py, street_presence.lvdash.json
├── frontend/
│   ├── sf_shelter_outreach_mapper.html  # the app (served at /)
│   ├── demo.html                  # animated replay: consent-first field capture
│   └── demo_street_counts.html    # animated replay: Percia -> anonymous street counts (pure HTML/CSS)
├── docs/
│   ├── DESIGN.md                  # frontend design tokens (Databricks DESIGN.md)
│   └── screenshot.png
└── backend/
    ├── requirements.txt           # runtime deps (requirements-dev.txt adds pytest)
    ├── config.py                  # env configuration (auto / live / simulation), reads backend/.env
    ├── schemas.py                 # request models (consent, telemetry, Percia events)
    ├── security.py                # Percia-Signature HMAC verification + X-Outreach-Key page auth
    ├── main.py                    # FastAPI routes
    ├── services/
    │   ├── databricks_service.py  # SQL Statement Execution API & Genie Conversation API
    │   ├── gemini_service.py      # field-note triage (async, with rule-based fallback)
    │   ├── percia_service.py      # server-side Percia API client: cameras / WHEP, event feed, watches
    │   ├── percia_sync.py         # catch-up from Percia's event feed into Databricks (on demand or timed)
    │   └── street_counts.py       # anonymous head counts: count extraction, row builder, stats rollups
    └── tests/                     # pytest suite, runs fully in simulation mode
```

---

## 4. Quickstart Instructions

```bash
# 1. Provision Databricks Unity Catalog Tables & Seed Data
# Copy databricks/setup.sql into your Databricks SQL Editor and run against your SQL Warehouse.
# Optional: deploy the ingest job, alerts and dashboard (section 5.4).

# 2. Configure & Launch Backend
cd backend
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
cp ../.env.example .env                              # then fill in what you have; blanks = simulation
python -m pytest                                     # offline test suite
uvicorn main:app --reload --port 8000                # Windows: ..\run_server.bat reload

# 3. Test Percia Field Webhook
curl -X POST http://localhost:8000/api/webhooks/percia \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "prc_soma_01",
    "watch_rule": "outreach team observes family or veteran group needing shelter navigation near 4th & Howard",
    "confidence": 0.93,
    "telemetry": { "lat": 37.7815, "lng": -122.4012, "neighborhood": "SoMa" },
    "consent": { "given": true, "photo_allowed": false, "method": "verbal", "recorded_by": "Team A" }
  }'
# Without "consent.given": true the API returns 403 and nothing is sent to Gemini or Databricks.
# Add -H "X-Outreach-Key: <value>" to every call here if OUTREACH_PAGE_KEY is set in backend/.env.

# 3b. Phone camera capture: open http://localhost:8000/ (or an https tunnel such as `ngrok http 8000`
#     on your phone), go to Field Notes -> Consent-First Field Capture.

# 3c. Percia detections -> anonymous street counts (Percia's own webhook format)
#     Each event is stored in sapiens_sf.homelessness.bronze_percia_sightings as a head count only.
#     Map watches to neighborhoods in backend/.env: PERCIA_WATCH_NEIGHBORHOODS={"w_abc123":"SoMa"}
#     The count comes from personCount/peopleCount/count if sent, else a number in the event text
#     ("3 people ..."), else 1. When PERCIA_WEBHOOK_SECRET is set, events must be signed by Percia.
curl http://localhost:8000/api/street-stats?days=7   # totals, by_day, by_neighborhood, by_hour

# 3d. Catch up from Percia's event feed (needs PERCIA_API_KEY with events:read); see section 5
curl -X POST http://localhost:8000/api/percia/sync                                  # since newest stored row
curl -X POST http://localhost:8000/api/percia/sync -H "Content-Type: application/json" \
  -d '{"since": "2026-11-01T00:00:00Z"}'                                            # history backfill
curl http://localhost:8000/api/percia/sync                                          # last run / error

# 4. Query Progress & Solutions via Databricks AI/BI Genie
curl -X POST http://localhost:8000/api/genie/ask \
  -H "Content-Type: application/json" \
  -d '{ "question": "Where are family waitlists backing up and how should we offset 711 Post and Embarcadero closures?" }'
```

---

## 5. Percia → Databricks Ingestion & Real-Time Street Analytics

Every Percia detection (`goal.met`) becomes one **anonymous** row in `sapiens_sf.homelessness.bronze_percia_sightings`: event id, watch, neighborhood, head count, time (UTC plus San Francisco local date/hour) and confidence. No image, identity or free-text description is stored (section 6). Three ingestion paths feed the same table and all deduplicate on Percia's stable event id, so they can run together safely.

| Path | Trigger | Latency | Use it for |
|---|---|---|---|
| **Webhook** `POST /api/webhooks/percia` | Percia pushes each event, HMAC-signed | seconds (`sql` sink) | the real-time path |
| **Feed catch-up** `POST /api/percia/sync` | on demand, or every `PERCIA_SYNC_INTERVAL_SECONDS` | one poll interval | events missed while the backend was down, history backfill, setups without a public webhook URL |
| **Streaming** (`PERCIA_INGEST_MODE=volume`) | backend lands JSON files; a file-arrival trigger starts the Auto Loader job | about 1–3 minutes | high event volume: no SQL warehouse statement per event |

### 5.1 Webhook (real time)
Percia sends `goal.met` events to `/api/webhooks/percia`. With `PERCIA_WEBHOOK_SECRET` set, unsigned or stale (>300 s) requests get `401`. The webhook body's `id` is the *delivery* id; the backend stores the stable `eventId`, the same id the event feed uses. If Databricks is unreachable the webhook answers `502` and Percia retries (up to 5 attempts within about 2 hours).

### 5.2 Feed catch-up and backfill
`POST /api/percia/sync` pages through Percia's `GET /api/events` (all watches, `type=goal.met`, 100 per page) and stores the results in one batched `MERGE`. Without a `since` it starts 10 minutes before the newest stored sighting; on an empty table it reaches back `PERCIA_SYNC_LOOKBACK_HOURS` (default 7 days). Live-test-run events, `goal.test` deliveries and sample events are skipped. Watch goals come from `GET /api/watches/mine` so feed rows are labelled like webhook rows. Set `PERCIA_SYNC_INTERVAL_SECONDS=300` to poll every 5 minutes in the background; `GET /api/percia/sync` and `/api/health` show the last run and any error. A run stops after `PERCIA_SYNC_MAX_PAGES` (`"complete": false`); the next run continues from the newest stored row.

### 5.3 How the head count is chosen
In order: a numeric `personCount` / `peopleCount` / `count` on the event, then a count in Percia's typed `outputs` (e.g. `{"people_count": 3}`), then a number stated in the event text ("3 people sleeping…"), else 1, because a met goal means at least one person. The row records which one was used in `count_source` (`payload`, `percia_outputs`, `event_text`, `default_one`). Map each watch to the neighborhood its camera covers with `PERCIA_WATCH_NEIGHBORHOODS`; unmapped watches are `Unassigned`.

### 5.4 Streaming ingest, alerts and dashboard (Databricks bundle)
`databricks/bundle` deploys three things on top of `setup.sql` (needs Databricks CLI ≥ 0.283.0):

* **`percia_landing_ingest` job:** serverless Python job started by a **file arrival trigger** on `/Volumes/sapiens_sf/homelessness/percia_landing/sightings/`. Auto Loader (`Trigger.AvailableNow`, the trigger serverless jobs support) appends new files to `bronze_percia_landing` exactly once via its checkpoint, then a `MERGE` copies unseen event ids into `bronze_percia_sightings` (`source_mode = 'VOLUME_STREAM'`). Only used with `PERCIA_INGEST_MODE=volume`; the backend then writes each batch as one JSON-lines file through the Files API, named by a hash of its event ids so a re-sent batch is not landed twice.
* **SQL alerts** (email to `alert_email`): **Street presence spike**, every 15 minutes, fires when one neighborhood's biggest group in the last hour exceeds `spike_threshold` (default 10). **Percia ingestion stale**, hourly, fires when nothing has been stored for `stale_hours` (default 6) and notifies again when data flows.
* **AI/BI dashboard "People on the Street — SF (Percia)":** today's estimate, sightings and reporting neighborhoods; 30-day daily trend by neighborhood; hour-of-day profile; biggest group per neighborhood; and the last 24 hours of anonymous sightings. Viewers query with their own Unity Catalog permissions (`embed_credentials: false`).

```bash
cd databricks/bundle
databricks bundle validate --var="warehouse_id=<sql-warehouse-id>" --var="alert_email=<team inbox>"
databricks bundle deploy   --var="warehouse_id=<sql-warehouse-id>" --var="alert_email=<team inbox>"
databricks bundle deploy -t prod --var=...   # dev target prefixes names and pauses triggers/schedules
```

Then set `PERCIA_INGEST_MODE=volume` in `backend/.env` to switch the backend to file landing. `sql` mode needs none of this; the alerts and dashboard work with either mode.

> **Verification status:** the backend paths (webhook, feed catch-up with pagination and deduplication, batched `MERGE`, volume landing) are covered by the offline test suite with fake Percia and Databricks endpoints. The bundle files follow Databricks' documented bundle schema and example bundles, but `databricks bundle validate` and a run against a live workspace have **not** been done yet: run `validate` first, and check the dashboard renders after the first deploy.

### 5.5 Reading the numbers
`/api/street-stats`, `gold_street_presence_daily` and `gold_street_presence_hourly` report `sightings` (detections), `people_detected` (sum of head counts, which counts a person again each time they are seen) and `estimated_people` (biggest group seen at once per neighborhood per day or hour: a **lower bound, not a census**). Add both views to your Genie space to ask questions like "which neighborhood had the most people on the street this week, and when?".

---

## 6. Human-in-the-Loop Guardrails (Eudaimonic Principle)

1. **No Automated Enforcement:** Percia and Gemini log resource needs (hydration, medical triage, shelter bed availability, family shelter waitlist referrals) strictly to assist **SFHOT** and nonprofit outreach navigators—never for surveillance or punitive action.
2. **Consent Before Capture:** `POST /api/webhooks/percia` rejects any observation without `consent.given = true`, and any photo without `consent.photo_allowed = true`. Photos are analyzed in memory and never stored, EXIF is stripped on the phone, locations are rounded to ~110 m, and `DELETE /api/observations/{event_id}` honors consent withdrawal.
3. **Mandatory Human Approval:** Every AI-generated intervention written to `sapiens_sf.homelessness.gold_intervention_kpis` defaults to `human_review_status = 'PENDING_REVIEW'` and requires explicit navigator sign-off via `POST /api/interventions/{kpi_id}/approve` before deployment tracking begins. Only `PENDING_REVIEW` items can be approved (otherwise `409`), and AI proposals leave numeric KPI columns `NULL` rather than inventing counts.
4. **Access Control:** Set `OUTREACH_PAGE_KEY` before exposing the server (e.g. via ngrok). When it is set, every data route (KPIs, approvals, Genie, captures, alerts, cameras, street stats, Percia sync) requires the `X-Outreach-Key` header. It is a shared demo key and is visible in the page source, so it does not identify a reviewer: real deployments need per-user auth (e.g. Databricks Apps / OAuth) so `approved_by` is trustworthy.
5. **Street Counts Are Anonymous:** Automated Percia detections have no consent, so `bronze_percia_sightings` keeps only a head count, the watch's neighborhood, time and confidence. Percia's free-text `reason` is read once for a number and never stored, and no image or location finer than the neighborhood is kept. The headline estimate is the largest group seen at once per neighborhood per day (a lower bound, not a census), because the same person can trigger many detections. The same rule holds on every ingestion path (webhook, feed catch-up, streaming files) and in the dashboard and alerts (section 5).
6. **No Personal Data in Logs:** Rejected (422) requests log only field names and error types, never notes or photo data.
