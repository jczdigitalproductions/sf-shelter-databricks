-- ============================================================================
-- Sapiens SF Shelter & Outreach Mapper — Databricks Unity Catalog Setup
-- Medallion Architecture: Bronze (Raw) -> Silver (Enriched) -> Gold (KPIs & AI)
-- ============================================================================

CREATE CATALOG IF NOT EXISTS sapiens_sf;
CREATE SCHEMA IF NOT EXISTS sapiens_sf.homelessness;

-- 1. BRONZE: Raw Percia Vision Webhooks & Field Outreach Logs
CREATE TABLE IF NOT EXISTS sapiens_sf.homelessness.bronze_field_observations (
  event_id STRING NOT NULL,
  captured_at TIMESTAMP NOT NULL,
  neighborhood STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  percia_watch_rule STRING NOT NULL,
  percia_confidence DOUBLE,
  detected_need_category STRING,      -- 'FAMILY_SHELTER', 'VETERAN_OUTREACH', 'MEDICAL_TRIAGE', 'DROP_IN_BED', 'FOOD_WATER', ...
  field_summary STRING,
  navigator_reflection_prompt STRING,
  frame_url STRING,                   -- always empty: photos are analyzed in memory, never stored
  source_mode STRING,
  recommended_aid STRING,             -- comma-separated aid items suggested by Gemini
  urgency STRING,                     -- 'IMMEDIATE', 'SAME_DAY', 'ROUTINE'
  photo_analyzed BOOLEAN,
  consent_given BOOLEAN NOT NULL,     -- API rejects any capture without consent
  consent_method STRING,              -- 'verbal', 'written', 'self_submitted'
  consent_recorded_by STRING
)
USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- MIGRATION: if bronze_field_observations already exists from an earlier run, add the consent columns:
-- ALTER TABLE sapiens_sf.homelessness.bronze_field_observations ADD COLUMNS (
--   recommended_aid STRING, urgency STRING, photo_analyzed BOOLEAN,
--   consent_given BOOLEAN, consent_method STRING, consent_recorded_by STRING
-- );
--
-- CONSENT WITHDRAWAL: DELETE /api/observations/{event_id} removes the row, but Delta keeps old file
-- versions for time travel. To purge withdrawn records physically, periodically run:
-- VACUUM sapiens_sf.homelessness.bronze_field_observations RETAIN 168 HOURS;

-- 2. SILVER: Shelter Sites, Capacity & Longitudinal Occupancy Tracking
CREATE TABLE IF NOT EXISTS sapiens_sf.homelessness.silver_shelter_sites (
  site_id STRING NOT NULL,
  site_name STRING NOT NULL,
  site_type STRING NOT NULL,           -- 'Navigation Center', 'Congregate Shelter', 'Drop-In / RISE', 'Street Outreach Zone'
  neighborhood STRING NOT NULL,
  address STRING NOT NULL,
  latitude DOUBLE NOT NULL,
  longitude DOUBLE NOT NULL,
  total_capacity INT,
  occupied_beds INT,
  available_beds INT,
  waitlist_count INT,
  occupancy_rate DOUBLE,
  closure_risk_flag BOOLEAN,
  access_pathway STRING,
  last_updated TIMESTAMP
)
USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- 3. GOLD: Longitudinal Progress KPIs & AI-Generated Solutions (Human-Reviewed)
CREATE TABLE IF NOT EXISTS sapiens_sf.homelessness.gold_intervention_kpis (
  kpi_id STRING NOT NULL,
  report_date DATE NOT NULL,
  neighborhood STRING NOT NULL,
  subpopulation STRING NOT NULL,       -- 'Adult-Only', 'Family', 'Veteran', 'TAY_Youth'
  sheltered_count INT,
  unsheltered_est INT,
  available_beds INT,
  waitlist_count INT,
  wow_unsheltered_delta_pct DOUBLE,
  bottleneck_flag STRING,
  ai_generated_action STRING,
  expected_bed_impact INT,
  human_review_status STRING,          -- 'PENDING_REVIEW', 'APPROVED_FOR_SFHOT', 'DEPLOYED'
  approved_by STRING,
  updated_at TIMESTAMP
)
USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- ============================================================================
-- SEED DATA: San Francisco 2026 PIT Count & HSH Shelter Capacity Signals
-- ============================================================================

-- INSERT OVERWRITE replaces the reference rows, so this script is safe to re-run.
INSERT OVERWRITE sapiens_sf.homelessness.silver_shelter_sites VALUES
  ('site_soma_rise', 'SoMa RISE Center', 'Drop-In / RISE', 'SoMa', '1076 Howard St, San Francisco, CA 94103', 37.7789, -122.4084, 75, 64, 11, 0, 0.853, false, 'Walk-in / SFHOT referral; 24/7 sobriety & stabilization', current_timestamp()),
  ('site_ecs_10th', 'ECS Sanctuary & Navigation', 'Congregate Shelter', 'SoMa', '123 10th St, San Francisco, CA 94103', 37.7753, -122.4143, 200, 192, 8, 24, 0.960, false, 'Coordinated Entry / SF311 adult shelter reservation', current_timestamp()),
  ('site_swords_vet', 'Swords to Plowshares Drop-In', 'Drop-In / RISE', 'SoMa', '1060 Howard St, San Francisco, CA 94103', 37.7793, -122.4079, 60, 48, 12, 5, 0.800, false, 'Veteran walk-in (DD-214 / VA enrollment assistance)', current_timestamp()),
  ('site_711_post', '711 Post Street Shelter', 'Congregate Shelter', 'Tenderloin', '711 Post St, San Francisco, CA 94109', 37.7876, -122.4137, 280, 260, 20, 45, 0.929, true, 'Adult Coordinated Entry (Scheduled closure transition)', current_timestamp()),
  ('site_embarcadero_safe', 'Embarcadero SAFE Navigation Center', 'Navigation Center', 'Embarcadero', '565 Beale St, San Francisco, CA 94105', 37.7863, -122.3905, 200, 196, 4, 38, 0.980, true, 'SFHOT street outreach placement (Planned closure site)', current_timestamp()),
  ('site_mission_cabins', 'Mission Cabins & Family Access', 'Navigation Center', 'Mission', '1979 Mission St, San Francisco, CA 94103', 37.7654, -122.4196, 120, 118, 2, 142, 0.983, false, 'Compass Family Access Point & SFHOT referral', current_timestamp()),
  -- Street outreach zone: no beds, so capacity/occupancy are NULL (not 0); 215 = corridor waitlist referrals.
  ('zone_soma_3rd_5th', 'SoMa 3rd–5th St Outreach Corridor', 'Street Outreach Zone', 'SoMa', 'Howard & 4th St Corridor, San Francisco, CA 94103', 37.7812, -122.3998, NULL, NULL, NULL, 215, NULL, false, 'SFHOT Mobile Team (628-652-8000) & SF311 dispatch', current_timestamp());

-- MERGE on kpi_id: re-running the script restores missing seed KPIs without duplicating them or
-- touching AI proposals (kpi_ai_*) or review decisions made since.
MERGE INTO sapiens_sf.homelessness.gold_intervention_kpis AS t
USING (SELECT * FROM VALUES
  ('kpi_2026_fam_01', DATE '2026-12-01', 'Mission / SoMa', 'Family', 1013, 461, 2, 670, 15.0, 'FAMILY_WAITLIST_SPIKE',
   'Convert 60 underutilized adult congregate beds and expand rapid hotel/master-lease family vouchers near Mission/SoMa school corridors; deploy 2 bilingual Compass navigators between 6–9 AM.',
   85, 'PENDING_REVIEW', NULL, current_timestamp()),
  ('kpi_2026_adu_02', DATE '2026-12-01', 'Tenderloin / Embarcadero', 'Adult-Only', 3476, 3010, 24, 185, -22.0, 'PLANNED_CLOSURE_DEFICIT',
   'Pre-assign 480 residents at 711 Post (280 beds) and Embarcadero SAFE (200 beds) to incoming stabilization/recovery beds (+424 citywide) 60 days prior to closure to prevent street re-entry.',
   424, 'APPROVED_FOR_SFHOT', 'Lead Outreach Coordinator', current_timestamp()),
  ('kpi_2026_vet_03', DATE '2026-12-01', 'SoMa (Howard St Corridor)', 'Veteran', 118, 209, 12, 19, -44.0, 'UNSHELTERED_VETERAN_SHARE',
   'Pair Swords to Plowshares (1060 Howard St) peer navigators with SFHOT afternoon sweeps along 3rd–5th St to connect the 64% unsheltered veteran cohort directly to HUD-VASH vouchers.',
   45, 'PENDING_REVIEW', NULL, current_timestamp())
  AS v(kpi_id, report_date, neighborhood, subpopulation, sheltered_count, unsheltered_est, available_beds,
       waitlist_count, wow_unsheltered_delta_pct, bottleneck_flag, ai_generated_action, expected_bed_impact,
       human_review_status, approved_by, updated_at)) AS s
ON t.kpi_id = s.kpi_id
WHEN NOT MATCHED THEN INSERT *;

-- ============================================================================
-- DATABRICKS APPS: grant the app's service principal access (README section 5).
-- Replace <app-sp-application-id> with the app's service principal application ID
-- (Apps -> your app -> Authorization), then uncomment and run.
-- ============================================================================
-- GRANT USE CATALOG ON CATALOG sapiens_sf TO `<app-sp-application-id>`;
-- GRANT USE SCHEMA ON SCHEMA sapiens_sf.homelessness TO `<app-sp-application-id>`;
-- GRANT SELECT ON TABLE sapiens_sf.homelessness.silver_shelter_sites TO `<app-sp-application-id>`;
-- GRANT SELECT, MODIFY ON TABLE sapiens_sf.homelessness.bronze_field_observations TO `<app-sp-application-id>`;
-- GRANT SELECT, MODIFY ON TABLE sapiens_sf.homelessness.gold_intervention_kpis TO `<app-sp-application-id>`;
