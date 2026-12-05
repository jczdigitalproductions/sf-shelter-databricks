# SF Shelter & Outreach Mapper — Databricks Backend & Agent Build Guide (`README.md`)

> **Hackathon Track:** Memory & Senses (`Sapiens Hackathon — 529 Labs × Entrepreneurs First`)
> **Core Thesis:** Augment human civic perception and outreach memory without replacing human judgment. Real-world field observations (Percia vision triggers + street outreach logs) and San Francisco 2026 Point-in-Time (PIT) / HSH shelter capacity data flow into a **Databricks Medallion Lakehouse**, which tracks longitudinal progress and generates human-reviewed intervention recommendations via **AI/BI Genie** and `ai_query()`.

---

## 1. System Architecture & Dual-Mode Operation

The backend runs in **Dual Mode** (`LIVE_API` vs. `SIMULATION`). Live mode uses Databricks SQL Warehouse and, when configured, Genie; simulation mode keeps observations and KPI updates in memory for local demos.

```mermaid
flowchart LR
    subgraph Inputs["Field and planning inputs"]
        P["Percia webhook<br/>event, watch rule, telemetry"]
        S["SF shelter / PIT baseline<br/>seeded by databricks/setup.sql"]
    end

    subgraph Backend["FastAPI backend"]
        API["API routes<br/>webhook · KPIs · solutions<br/>approval · Genie"]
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
            SILVER[("Silver<br/>shelter sites and capacity")]
            GOLD[("Gold<br/>intervention KPIs and review status")]
        end
        AI["ai_query()<br/>solution generation"]
    end

    subgraph Prototype["Separate browser prototype — not wired to backend"]
        UI["Standalone HTML mapper<br/>client-side demo data"]
        WEBG["Gemini API<br/>Canvas runtime, when available"]
        UI -->|"direct prompt request"| WEBG
    end

    P -->|"POST /api/webhooks/percia"| API
    API --> G -->|"structured note"| API
    API --> DB
    S -. "seeded tables" .-> SILVER
    S -. "seeded KPIs" .-> GOLD
    DB --> MODE
    MODE -->|"SIMULATION"| SIM
    MODE -->|"LIVE_API"| SQL
    SQL -->|"insert observation"| BRONZE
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
    class P,S external
    class API,G,DB service
    class SQL,GENIE,AI,WEBG databricks
    class UI prototype
    class BRONZE bronze
    class SILVER silver
    class GOLD gold
    class SIM,MODE sim
```

**Integration boundary:** `sf_shelter_outreach_mapper.html` is a standalone client-side prototype. Its prompts call Gemini directly when the Canvas runtime provides access; its interactions do not call the FastAPI backend or persist to Databricks. The live backend flow starts at the Percia webhook/API and uses Gemini and Databricks only when their credentials and configuration are available.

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
├── .env.example
├── databricks/
│   └── setup.sql                  # Unity Catalog Bronze/Silver/Gold DDL + 2026 SF seed data
└── backend/
    ├── requirements.txt
    ├── config.py                  # Dual-mode env configuration (LIVE_API vs SIMULATION)
    ├── main.py                    # FastAPI server (Percia webhook, Genie query, KPI approval)
    └── services/
        ├── databricks_service.py  # SQL Statement Execution API & Genie Conversation API
        └── gemini_service.py      # Multimodal field note triage & human-in-the-loop prompts
```

---

## 4. Quickstart Instructions

```bash
# 1. Provision Databricks Unity Catalog Tables & Seed Data
# Copy databricks/setup.sql into your Databricks SQL Editor and run against your SQL Warehouse.

# 2. Configure & Launch Backend
cd backend
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp ../.env.example .env
uvicorn main:app --reload --port 8000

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
# Add -H "X-Outreach-Key: <value>" if OUTREACH_PAGE_KEY is set in backend/.env.

# 3b. Phone camera capture: open http://localhost:8000/ (or an https tunnel such as `ngrok http 8000`
#     on your phone), go to Field Notes -> Consent-First Field Capture.

# 4. Query Progress & Solutions via Databricks AI/BI Genie
curl -X POST http://localhost:8000/api/genie/ask \
  -H "Content-Type: application/json" \
  -d '{ "question": "Where are family waitlists backing up and how should we offset 711 Post and Embarcadero closures?" }'
```

---

## 5. Human-in-the-Loop Guardrails (Eudaimonic Principle)

1. **No Automated Enforcement:** Percia and Gemini log resource needs (hydration, medical triage, shelter bed availability, family shelter waitlist referrals) strictly to assist **SFHOT** and nonprofit outreach navigators—never for surveillance or punitive action.
2. **Consent Before Capture:** `POST /api/webhooks/percia` rejects any observation without `consent.given = true`, and any photo without `consent.photo_allowed = true`. Photos are analyzed in memory and never stored, EXIF is stripped on the phone, locations are rounded to ~110 m, and `DELETE /api/observations/{event_id}` honors consent withdrawal.
3. **Mandatory Human Approval:** Every AI-generated intervention written to `sapiens_sf.homelessness.gold_intervention_kpis` defaults to `human_review_status = 'PENDING_REVIEW'` and requires explicit navigator sign-off via `POST /api/interventions/{kpi_id}/approve` before deployment tracking begins.
