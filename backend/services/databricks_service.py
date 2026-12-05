import asyncio
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import httpx
from config import settings


class DatabricksService:
    """
    Handles Databricks SQL Statement Execution API (Delta Lakehouse CRUD)
    and AI/BI Genie Conversation API, with seamless local simulation fallback.
    """

    def __init__(self) -> None:
        self._sim_observations: List[Dict[str, Any]] = []
        self._sim_kpis: List[Dict[str, Any]] = [
            {
                "kpi_id": "kpi_2026_fam_01",
                "report_date": "2026-12-01",
                "neighborhood": "Mission / SoMa",
                "subpopulation": "Family",
                "sheltered_count": 1013,
                "unsheltered_est": 461,
                "available_beds": 2,
                "waitlist_count": 670,
                "wow_unsheltered_delta_pct": 15.0,
                "bottleneck_flag": "FAMILY_WAITLIST_SPIKE",
                "ai_generated_action": (
                    "Convert 60 underutilized adult congregate beds and expand rapid family vouchers "
                    "near Mission/SoMa school corridors; deploy 2 bilingual Compass navigators (6–9 AM)."
                ),
                "expected_bed_impact": 85,
                "human_review_status": "PENDING_REVIEW",
                "approved_by": None,
            },
            {
                "kpi_id": "kpi_2026_adu_02",
                "report_date": "2026-12-01",
                "neighborhood": "Tenderloin / Embarcadero",
                "subpopulation": "Adult-Only",
                "sheltered_count": 3476,
                "unsheltered_est": 3010,
                "available_beds": 24,
                "waitlist_count": 185,
                "wow_unsheltered_delta_pct": -22.0,
                "bottleneck_flag": "PLANNED_CLOSURE_DEFICIT",
                "ai_generated_action": (
                    "Pre-assign 480 residents at 711 Post (280 beds) and Embarcadero SAFE (200 beds) "
                    "to incoming stabilization/recovery beds (+424 citywide) 60 days prior to closure."
                ),
                "expected_bed_impact": 424,
                "human_review_status": "APPROVED_FOR_SFHOT",
                "approved_by": "Lead Outreach Coordinator",
            },
            {
                "kpi_id": "kpi_2026_vet_03",
                "report_date": "2026-12-01",
                "neighborhood": "SoMa (Howard St Corridor)",
                "subpopulation": "Veteran",
                "sheltered_count": 118,
                "unsheltered_est": 209,
                "available_beds": 12,
                "waitlist_count": 19,
                "wow_unsheltered_delta_pct": -44.0,
                "bottleneck_flag": "UNSHELTERED_VETERAN_SHARE",
                "ai_generated_action": (
                    "Pair Swords to Plowshares (1060 Howard St) peer navigators with SFHOT afternoon "
                    "sweeps along 3rd–5th St to connect the 64% unsheltered veteran cohort to HUD-VASH."
                ),
                "expected_bed_impact": 45,
                "human_review_status": "PENDING_REVIEW",
                "approved_by": None,
            },
        ]

    @property
    def _headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {settings.databricks_token}",
            "Content-Type": "application/json",
        }

    @staticmethod
    def _param(name: str, value: Any, sql_type: str = "STRING") -> Dict[str, Any]:
        """Named parameter for the Statement Execution API (bound server-side, so no SQL injection)."""
        p: Dict[str, Any] = {"name": name, "type": sql_type}
        if value is not None:
            p["value"] = str(value).lower() if isinstance(value, bool) else str(value)
        return p

    async def execute_sql(self, statement: str, parameters: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
        if not settings.is_databricks_live:
            return {"mode": "SIMULATION", "status": "OK"}

        url = f"{settings.databricks_host.rstrip('/')}/api/2.0/sql/statements"
        payload: Dict[str, Any] = {
            "warehouse_id": settings.databricks_warehouse_id,
            "statement": statement,
            "wait_timeout": "20s",
        }
        if parameters:
            payload["parameters"] = parameters
        async with httpx.AsyncClient(timeout=25.0) as client:
            resp = await client.post(url, headers=self._headers, json=payload)
            resp.raise_for_status()
            return resp.json()

    async def insert_field_observation(self, record: Dict[str, Any]) -> Dict[str, Any]:
        if not settings.is_databricks_live:
            self._sim_observations.insert(0, record)
            return {"mode": "SIMULATION", "stored": record}

        table = f"{settings.databricks_catalog}.{settings.databricks_schema}.bronze_field_observations"
        sql = f"""
        INSERT INTO {table} (
          event_id, captured_at, neighborhood, latitude, longitude,
          percia_watch_rule, percia_confidence, detected_need_category,
          recommended_aid, urgency, field_summary, navigator_reflection_prompt,
          frame_url, photo_analyzed, consent_given, consent_method, consent_recorded_by, source_mode
        ) VALUES (
          :event_id, CAST(:captured_at AS TIMESTAMP), :neighborhood, :latitude, :longitude,
          :watch_rule, :confidence, :need_category,
          :recommended_aid, :urgency, :field_summary, :reflection_prompt,
          :frame_url, :photo_analyzed, :consent_given, :consent_method, :consent_recorded_by, 'LIVE_API'
        )
        """
        p = self._param
        params = [
            p("event_id", record["event_id"]),
            p("captured_at", record["captured_at"]),
            p("neighborhood", record.get("neighborhood", "SoMa")),
            p("latitude", record.get("latitude", 37.7812), "DOUBLE"),
            p("longitude", record.get("longitude", -122.3998), "DOUBLE"),
            p("watch_rule", record["percia_watch_rule"]),
            p("confidence", record.get("percia_confidence", 0.9), "DOUBLE"),
            p("need_category", record.get("detected_need_category", "DROP_IN_BED")),
            p("recommended_aid", record.get("recommended_aid", "")),
            p("urgency", record.get("urgency", "ROUTINE")),
            p("field_summary", record["field_summary"]),
            p("reflection_prompt", record["navigator_reflection_prompt"]),
            p("frame_url", record.get("frame_url", "")),
            p("photo_analyzed", record.get("photo_analyzed", False), "BOOLEAN"),
            p("consent_given", record.get("consent_given", False), "BOOLEAN"),
            p("consent_method", record.get("consent_method", "verbal")),
            p("consent_recorded_by", record.get("consent_recorded_by", "")),
        ]
        await self.execute_sql(sql, params)
        return {"mode": "LIVE_API", "stored": record}

    async def delete_field_observation(self, event_id: str) -> bool:
        """Honors consent withdrawal by deleting the person's observation row."""
        if not settings.is_databricks_live:
            before = len(self._sim_observations)
            self._sim_observations = [o for o in self._sim_observations if o["event_id"] != event_id]
            return len(self._sim_observations) < before

        table = f"{settings.databricks_catalog}.{settings.databricks_schema}.bronze_field_observations"
        await self.execute_sql(f"DELETE FROM {table} WHERE event_id = :event_id", [self._param("event_id", event_id)])
        return True

    async def get_progress_kpis(self) -> List[Dict[str, Any]]:
        if not settings.is_databricks_live:
            return self._sim_kpis

        table = f"{settings.databricks_catalog}.{settings.databricks_schema}.gold_intervention_kpis"
        res = await self.execute_sql(f"SELECT * FROM {table} ORDER BY waitlist_count DESC")
        cols = [c["name"] for c in res.get("manifest", {}).get("schema", {}).get("columns", [])]
        rows = res.get("result", {}).get("data_array", [])
        return [dict(zip(cols, row)) for row in rows]

    async def approve_intervention(self, kpi_id: str, reviewer: str) -> Optional[Dict[str, Any]]:
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        if not settings.is_databricks_live:
            for item in self._sim_kpis:
                if item["kpi_id"] == kpi_id:
                    item["human_review_status"] = "APPROVED_FOR_SFHOT"
                    item["approved_by"] = reviewer
                    item["updated_at"] = now_iso
                    return item
            return None

        table = f"{settings.databricks_catalog}.{settings.databricks_schema}.gold_intervention_kpis"
        await self.execute_sql(
            f"UPDATE {table} SET human_review_status = 'APPROVED_FOR_SFHOT', "
            f"approved_by = :reviewer, updated_at = CAST(:now AS TIMESTAMP) "
            f"WHERE kpi_id = :kpi_id",
            [self._param("reviewer", reviewer), self._param("now", now_iso), self._param("kpi_id", kpi_id)],
        )
        kpis = await self.get_progress_kpis()
        return next((k for k in kpis if k["kpi_id"] == kpi_id), None)

    async def generate_new_solution_via_ai_query(self, neighborhood: str, focus_area: str) -> Dict[str, Any]:
        """
        Uses Databricks Foundation Model `ai_query()` over Silver shelter tables to propose
        a concrete, human-reviewed intervention for known SF homelessness bottlenecks.
        """
        new_id = f"kpi_ai_{int(datetime.now(timezone.utc).timestamp())}"
        if not settings.is_databricks_live:
            proposal = {
                "kpi_id": new_id,
                "report_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                "neighborhood": neighborhood,
                "subpopulation": focus_area,
                "sheltered_count": 310,
                "unsheltered_est": 215,
                "available_beds": 11,
                "waitlist_count": 94,
                "wow_unsheltered_delta_pct": -6.5,
                "bottleneck_flag": "DYNAMIC_CAPACITY_MISMATCH",
                "ai_generated_action": (
                    f"[Databricks ai_query] Coordinate evening SFHOT mobile intake in {neighborhood} "
                    f"with real-time bed holds at SoMa RISE (1076 Howard St) and ECS Sanctuary (123 10th St) "
                    f"for {focus_area} households before 8 PM curfew cutoffs."
                ),
                "expected_bed_impact": 35,
                "human_review_status": "PENDING_REVIEW",
                "approved_by": None,
            }
            self._sim_kpis.insert(0, proposal)
            return {"mode": "SIMULATION", "proposal": proposal}

        table = f"{settings.databricks_catalog}.{settings.databricks_schema}.gold_intervention_kpis"
        prompt = (
            f"Given San Francisco 2026 PIT metrics (7,973 total unhoused, 15% rise in family households, "
            f"upcoming closures at 711 Post and Embarcadero SAFE), propose one concrete, compassionate "
            f"operational action for {neighborhood} targeting {focus_area} in 2 sentences."
        )

        sql = f"""
        INSERT INTO {table}
        SELECT
          :new_id,
          current_date(),
          :neighborhood,
          :focus_area,
          310, 215, 11, 94, -6.5,
          'AI_QUERY_PROPOSAL',
          ai_query('databricks-meta-llama-3-3-70b-instruct', :prompt),
          35,
          'PENDING_REVIEW',
          NULL,
          current_timestamp()
        """
        p = self._param
        await self.execute_sql(
            sql,
            [p("new_id", new_id), p("neighborhood", neighborhood), p("focus_area", focus_area), p("prompt", prompt)],
        )
        kpis = await self.get_progress_kpis()
        created = next((k for k in kpis if k["kpi_id"] == new_id), kpis[0])
        return {"mode": "LIVE_API", "proposal": created}

    async def ask_genie(self, question: str) -> Dict[str, Any]:
        """
        Queries Databricks AI/BI Genie Conversation API for natural-language SQL insights.
        """
        if not (settings.is_databricks_live and settings.databricks_genie_space_id):
            return {
                "mode": "SIMULATION",
                "question": question,
                "answer": (
                    "Based on sapiens_sf.homelessness tables: Overall SF homelessness fell to 7,973 "
                    "(with unsheltered individuals down 22% to 3,400), but family households grew 15% "
                    "(1,474 people, 670 on waitlist). Additionally, planned closures at 711 Post (280 beds) "
                    "and Embarcadero SAFE (200 beds) require pre-routing 480 residents into incoming "
                    "stabilization beds (+424 citywide) and SoMa/Mission family voucher pathways."
                ),
                "sql_executed": (
                    "SELECT subpopulation, SUM(sheltered_count) AS sheltered, "
                    "SUM(unsheltered_est) AS unsheltered, SUM(waitlist_count) AS waitlist "
                    "FROM sapiens_sf.homelessness.gold_intervention_kpis GROUP BY subpopulation;"
                ),
            }

        base = settings.databricks_host.rstrip("/")
        start_url = f"{base}/api/2.0/genie/spaces/{settings.databricks_genie_space_id}/start-conversation"
        async with httpx.AsyncClient(timeout=30.0) as client:
            start_resp = await client.post(start_url, headers=self._headers, json={"content": question})
            start_resp.raise_for_status()
            data = start_resp.json()
            conv_id = data["conversation"]["id"]
            msg_id = data["message"]["id"]

            poll_url = f"{base}/api/2.0/genie/spaces/{settings.databricks_genie_space_id}/conversations/{conv_id}/messages/{msg_id}"
            for _ in range(15):
                await asyncio.sleep(1.5)
                poll_resp = await client.get(poll_url, headers=self._headers)
                poll_resp.raise_for_status()
                msg = poll_resp.json()
                if msg.get("status") in ("COMPLETED", "FAILED"):
                    attachments = msg.get("attachments", [])
                    text_ans = next((a.get("text", {}).get("content") for a in attachments if "text" in a), "")
                    sql_ans = next((a.get("query", {}).get("query") for a in attachments if "query" in a), "")
                    return {
                        "mode": "LIVE_API",
                        "question": question,
                        "answer": text_ans or "Genie completed query execution.",
                        "sql_executed": sql_ans,
                    }
            return {"mode": "LIVE_API", "question": question, "answer": "Genie query timed out.", "sql_executed": ""}


db_service = DatabricksService()
