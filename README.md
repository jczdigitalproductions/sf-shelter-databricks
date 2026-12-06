# SF Shelter & Outreach Mapper — Databricks Backend

> **Hackathon Track:** Memory & Senses (`Sapiens Hackathon — 529 Labs × Entrepreneurs First`)
> **Core Thesis:** Augment human civic perception and outreach memory without replacing human judgment. Consented field observations (outreach captures and Percia vision alerts) and San Francisco shelter capacity data flow into a **Databricks Medallion Lakehouse** in Unity Catalog, where **AI/BI Genie** answers questions over the tables and `ai_query()` drafts intervention proposals that a navigator must approve.

**Jump to:** [Features](#features-at-a-glance) · [Architecture](#1-architecture) · [Quickstart](#4-quickstart-local) · [Deploy on Databricks Apps](#5-deploy-on-databricks-apps) · [Guardrails](#6-human-in-the-loop-guardrails) · [Roadmap](#7-roadmap-not-in-this-repo-yet)

---

![SF Shelter & Outreach Mapper: San Francisco map of shelters, navigation centers and outreach zones with filters, a Percia live camera panel in Field Notes, and the 6th & Howard Outreach Corridor site details](docs/screenshot.png)

<sub>The mapper with a live Percia camera (iPhone) in Field Notes and the 6th &amp; Howard outreach corridor selected.</sub>

## Features at a glance

| | Feature | What it does | Where |
|---|---|---|---|
| 🗺️ | **Outreach mapper** | Map of SF shelters, navigation centers, drop-ins and outreach zones with filters, site details, Stats and Field Notes tabs | `frontend/sf_shelter_outreach_mapper.html` (served at `/`) |
| 🤝 | **Consent-first field capture** | A worker asks first; needs, approximate location and an optional photo are recorded only with consent; photos are never stored; consent can be withdrawn | Field Notes tab · `POST /api/webhooks/percia` · `DELETE /api/observations/{id}` |
| ✨ | **Gemini needs triage** | Turns a consented capture into a need category, urgency, aid to bring and a question to ask the person; rule-based fallback if Gemini is not configured or fails | `backend/services/gemini_service.py` |
| 🧱 | **Databricks lakehouse** | Unity Catalog Bronze/Silver/Gold Delta tables with re-runnable seed data; parameterized SQL through the Statement Execution API, with failures reported, never hidden | `databricks/setup.sql` · `backend/services/databricks_service.py` |
| 💬 | **Ask Genie** | Natural-language questions over the governed tables via the AI/BI Genie Conversation API. The page shows Genie's answer, **the SQL Genie actually ran** and its result rows; optional on-behalf-of-user auth on Databricks Apps | Header button · `POST /api/genie/ask` |
| ✅ | **Human-approved AI proposals** | `ai_query()` drafts an action grounded in the rows of `silver_shelter_sites`; numeric KPI columns stay `NULL`; proposals stay `PENDING_REVIEW` until a navigator approves | `POST /api/solutions/generate` · `POST /api/interventions/{id}/approve` |
| 📷 | **Percia live vision** | Signed `goal.met` webhooks raise in-memory alerts for a worker to go and ask (nothing about the person is stored); live WebRTC camera view with snapshot fallback | `POST /api/webhooks/percia` · `/api/percia/cameras/*` |
| ☁️ | **Runs on Databricks Apps** | `app.yaml` with resource-backed env vars, SDK unified auth (service principal, no tokens in code), approver identity from the signed-in Databricks user | `app.yaml` · section 5 |
| 🧪 | **Offline tests** | 20 pytest tests, including live-mode behaviour against a fake Databricks API | `backend/tests` |

---

## 1. Architecture

The backend runs in **dual mode**: `LIVE_API` when Databricks credentials are present, `SIMULATION` (in-memory data, clearly labelled in every response) otherwise. `GET /api/health` reports the mode of Databricks, Genie and Gemini, and whether it is running locally or on Databricks Apps.

```mermaid
flowchart LR
    subgraph Inputs["Field and planning inputs"]
        W["Outreach worker<br/>consented capture"]
        P["Percia webhook<br/>goal.met alert"]
        S["SF shelter / PIT baseline<br/>seeded by databricks/setup.sql"]
    end

    subgraph Backend["FastAPI backend (local or Databricks Apps)"]
        API["API routes<br/>capture · alerts · KPIs<br/>proposals · approval · Genie"]
        G["Gemini service<br/>needs triage + fallback"]
        DB["Databricks service<br/>SDK auth · statement polling"]
    end

    subgraph Databricks["Databricks"]
        SQL["SQL Statement Execution API"]
        GENIE["AI/BI Genie Conversation API"]
        AI["ai_query()<br/>serving endpoint"]
        subgraph UC["Unity Catalog: sapiens_sf.homelessness"]
            BRONZE[("Bronze<br/>field observations")]
            SILVER[("Silver<br/>shelter sites and capacity")]
            GOLD[("Gold<br/>intervention KPIs and review status")]
        end
    end

    UI["Mapper page<br/>frontend/"] -->|"capture · Genie · cameras"| API
    W --> UI
    P -->|"HMAC-signed"| API
    API --> G
    API --> DB
    DB --> SQL
    DB --> GENIE
    SQL -->|"insert / delete"| BRONZE
    SQL -->|"read · approve"| GOLD
    SQL -->|"proposal"| AI
    SILVER -->|"rows as context"| AI --> GOLD
    GENIE --> SILVER
    GENIE --> GOLD
    S -. "seed" .-> SILVER
    S -. "seed" .-> GOLD
```

**Integration boundary:** the map pins, district stats and the "Simulate Percia Watch Trigger" demo notes are client-side data and are **not** persisted (the page says so). Consent-first capture, consent withdrawal, Percia alerts, live cameras and **Ask Genie** call the backend. If the page cannot reach the backend, Ask Genie falls back to Gemini over the page's own data and labels the answer **"OFFLINE · GEMINI OVER PAGE DATA (NOT GENIE)"**, with no SQL shown.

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

---

## 3. Repository Structure

```text
sf-shelter-databricks/
├── README.md
├── app.yaml                       # Databricks Apps runtime config (command + resource-backed env vars)
├── requirements.txt               # runtime deps (installed by Databricks Apps; backend/ points here)
├── .env.example                   # template for backend/.env (local runs)
├── run_server.bat                 # Windows launcher (run_server.bat reload)
├── databricks/
│   └── setup.sql                  # Unity Catalog Bronze/Silver/Gold DDL + re-runnable seed data + grants
├── frontend/
│   └── sf_shelter_outreach_mapper.html  # the app (served at /)
├── docs/
│   └── screenshot.png
└── backend/
    ├── requirements.txt           # -r ../requirements.txt
    ├── requirements-dev.txt       # adds pytest
    ├── config.py                  # settings from env / backend/.env (auto / live / simulation)
    ├── main.py                    # FastAPI routes, consent gate, Percia signature check, page key
    ├── services/
    │   ├── databricks_service.py  # SDK auth, Statement Execution API, ai_query proposals, Genie
    │   ├── gemini_service.py      # field-note triage (non-blocking, with rule-based fallback)
    │   └── percia_service.py      # server-side Percia API client: cameras / WHEP / thumbnails
    └── tests/                     # pytest suite, runs fully offline
```

---

## 4. Quickstart (local)

```bash
# 1. Provision Unity Catalog tables and seed data
#    Run databricks/setup.sql in the Databricks SQL editor against your SQL warehouse (safe to re-run).

# 2. Configure and launch the backend
cd backend
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
cp ../.env.example .env                              # fill in what you have; blanks = simulation
python -m pytest                                     # offline test suite
uvicorn main:app --reload --port 8000                # Windows: ..\run_server.bat reload
# Open http://localhost:8000/ (for a phone: ngrok http 8000 and open the https URL)

# 3. Consent-first capture (the API refuses it with 403 unless consent.given is true)
curl -X POST http://localhost:8000/api/webhooks/percia \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "prc_soma_01",
    "watch_rule": "family of four needs shelter navigation near 4th & Howard",
    "telemetry": { "lat": 37.7815, "lng": -122.4012, "neighborhood": "SoMa" },
    "consent": { "given": true, "photo_allowed": false, "method": "verbal", "recorded_by": "Team A" }
  }'

# 4. Ask Genie (returns the answer, the SQL Genie ran and up to 20 result rows)
curl -X POST http://localhost:8000/api/genie/ask \
  -H "Content-Type: application/json" \
  -d '{ "question": "Which SoMa sites have open beds right now?" }'

# 5. Draft and approve an intervention
curl -X POST http://localhost:8000/api/solutions/generate -H "Content-Type: application/json" \
  -d '{ "neighborhood": "SoMa", "focus_area": "Veteran" }'
curl -X POST http://localhost:8000/api/interventions/<kpi_id>/approve -H "Content-Type: application/json" \
  -d '{ "reviewer": "Outreach Lead" }'        # 409 if it is not PENDING_REVIEW
# Add -H "X-Outreach-Key: <value>" to every call if OUTREACH_PAGE_KEY is set in backend/.env.
```

Locally, Databricks auth uses a personal access token (`DATABRICKS_TOKEN`). Create a Genie space over `silver_shelter_sites` and `gold_intervention_kpis` (and `bronze_field_observations` if you want Genie to see field notes), then put its ID in `DATABRICKS_GENIE_SPACE_ID`.

---

## 5. Deploy on Databricks Apps

The repo follows the [Databricks Apps Cookbook](https://apps-cookbook.dev/docs/category/fastapi) FastAPI pattern: `app.yaml` at the root, credentials from the platform, resource IDs from app resources rather than code.

1. **Create the app** (Compute → Apps → Create app → Custom) and point it at this repo or a workspace copy of it.
2. **Add app resources** with these resource keys (they match `valueFrom` in `app.yaml`):

   | Resource key | Type | Permission |
   |---|---|---|
   | `sql-warehouse` | SQL warehouse | Can use |
   | `genie-space` | Genie space | Can run |
   | `serving-endpoint` | Serving endpoint (e.g. `databricks-meta-llama-3-3-70b-instruct`) | Can query |
   | `gemini-api-key` | Secret holding your Gemini API key | Can read |

3. **Grant the app's service principal** access to the tables: uncomment and run the `GRANT` block at the end of `databricks/setup.sql` with the service principal's application ID. Share the Genie space with it too.
4. **Deploy.** Databricks Apps installs `requirements.txt` and runs `uvicorn main:app --app-dir backend`. It injects `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`; the Databricks SDK uses them for OAuth, so no token is stored anywhere.
5. **Check** `GET /api/health`: it should report `"runtime": "DATABRICKS_APPS"` and `LIVE_API`.

What changes on Databricks Apps:

* **Sign-in and identity.** Databricks signs users in before they reach the app, so `OUTREACH_PAGE_KEY` is not needed. Approvals record the signed-in user's email (`X-Forwarded-Email`) as `approved_by`. Locally, where there is no sign-in, the typed name is stored with "(self-declared)", and forwarded headers are ignored so they cannot be spoofed.
* **Genie as the user (optional).** Enable user authorization for the app with the Genie scope, then set `DATABRICKS_GENIE_ON_BEHALF_OF_USER` to `"true"` in `app.yaml`. Genie then runs with the user's own token (`X-Forwarded-Access-Token`), so Unity Catalog permissions, row filters and column masks apply per person.
* **Percia webhooks.** Every request to a Databricks App must be authenticated by Databricks, so Percia cannot POST to it directly. Keep a small receiver for Percia's webhooks outside the app (for example the local backend behind ngrok), or poll Percia's event feed (see the roadmap).

---

## 6. Human-in-the-Loop Guardrails

1. **No automated enforcement:** Percia and Gemini log resource needs strictly to assist **SFHOT** and nonprofit outreach navigators, never for surveillance or punitive action.
2. **Consent before capture:** `POST /api/webhooks/percia` rejects any observation without `consent.given = true` (403) and any photo without `consent.photo_allowed = true`. Photos are analyzed in memory and never stored, EXIF is stripped on the phone, locations are rounded to ~110 m, and `DELETE /api/observations/{event_id}` honors consent withdrawal. Delta keeps old file versions for time travel, so run the `VACUUM` noted in `setup.sql` to purge withdrawn records physically.
3. **Mandatory human approval:** every `ai_query()` proposal starts `PENDING_REVIEW` and needs navigator sign-off via `POST /api/interventions/{kpi_id}/approve`. Only `PENDING_REVIEW` items can be approved (otherwise `409`); the `UPDATE` re-checks the status, so two reviewers cannot both approve. Proposals leave numeric KPI columns `NULL` instead of inventing counts.
4. **Access control:** locally, set `OUTREACH_PAGE_KEY` before exposing the server (e.g. via ngrok); every data route (captures, withdrawal, KPIs, proposals, approvals, Genie, alerts, cameras) then requires the `X-Outreach-Key` header. It is a shared demo key visible in the page source, not per-user auth; on Databricks Apps the platform's sign-in replaces it.
5. **Percia alerts carry nothing about the person:** automated detections have no consent, so they are kept in memory only (last 50) and never written to Databricks. Webhooks are HMAC-verified and rejected if older than 5 minutes.
6. **No personal data in logs:** rejected (422) requests log only field paths and error types, never the body or submitted values. Tokens are never logged.
7. **Failures are visible:** a failed or timed-out SQL statement or Genie call returns `502` with the reason; it is never reported as stored.

---

## 7. Roadmap (not in this repo yet)

These were designed but are not implemented here:

* **Anonymous street counts** from Percia detections (`bronze_percia_sightings`, daily/hourly Gold views, `GET /api/street-stats`, the Stats tab's "People on the Street" card).
* **Percia event-feed catch-up and backfill** (`POST /api/percia/sync`), which also solves webhooks on Databricks Apps.
* **Databricks Asset Bundle** with an Auto Loader ingest job, SQL alerts (presence spike, stale ingestion) and an AI/BI dashboard.
* **Animated replay demos** of the capture flow and street counts.
* **MLflow tracing** of Gemini and `ai_query()` calls.
