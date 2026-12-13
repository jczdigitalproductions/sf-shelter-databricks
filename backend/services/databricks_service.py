import asyncio
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import httpx
from databricks.sdk.core import Config
from config import settings


class DatabricksError(Exception):
    """A Databricks SQL statement or Genie call did not succeed."""


class AlreadyReviewedError(Exception):
    """Approval was requested for an intervention that is no longer PENDING_REVIEW."""


STATEMENT_DONE = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
STATEMENT_POLL_SECONDS = 1.5
STATEMENT_MAX_WAIT_SECONDS = 60
GENIE_DONE = {"COMPLETED", "FAILED", "CANCELLED", "QUERY_RESULT_EXPIRED"}
GENIE_MAX_POLLS = 30
GENIE_MAX_ROWS = 20
ENDPOINT_NAME = re.compile(r"^[A-Za-z0-9_.\-]{1,128}$")


class DatabricksService:
    """
    Handles Databricks SQL Statement Execution API (Delta Lakehouse CRUD)
    and AI/BI Genie Conversation API, with seamless local simulation fallback.
    """

    def __init__(self) -> None:
        self._cfg: Optional[Config] = None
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

    # ------------------------------------------------------------------ helpers

    def _config(self) -> Config:
        """
        Databricks SDK unified authentication (the Databricks Apps Cookbook pattern): a personal access
        token locally, or the app's service principal (OAuth M2M) on Databricks Apps. The SDK fetches and
        refreshes OAuth tokens itself.
        """
        if self._cfg is None:
            if settings.databricks_token:
                self._cfg = Config(host=settings.databricks_host, token=settings.databricks_token)
            else:
                self._cfg = Config(
                    host=settings.databricks_host,
                    client_id=settings.databricks_client_id,
                    client_secret=settings.databricks_client_secret,
                )
        return self._cfg

    async def _auth_headers(self) -> Dict[str, str]:
        """
        OAuth/PAT headers from the SDK. Building the config and refreshing tokens can make network calls,
        so this runs in a worker thread to keep the async server responsive.
        """
        def build() -> Dict[str, str]:
            return self._config().authenticate()

        try:
            auth = await asyncio.to_thread(build)
        except Exception as exc:  # SDK raises ValueError and friends for bad host/credentials
            self._cfg = None  # retry configuration on the next call
            raise DatabricksError(f"authentication failed ({type(exc).__name__}): check DATABRICKS_HOST and credentials") from exc
        return {**auth, "Content-Type": "application/json"}

    @staticmethod
    def _user_headers(user_token: str) -> Dict[str, str]:
        return {"Authorization": f"Bearer {user_token}", "Content-Type": "application/json"}

    @property
    def _base(self) -> str:
        host = settings.databricks_host.strip().rstrip("/")
        return host if host.startswith("https://") else f"https://{host.removeprefix('http://')}"

    def _table(self, name: str) -> str:
        return f"{settings.databricks_catalog}.{settings.databricks_schema}.{name}"

    @staticmethod
    def _param(name: str, value: Any, sql_type: str = "STRING") -> Dict[str, Any]:
        """Named parameter for the Statement Execution API (bound server-side, so no SQL injection)."""
        p: Dict[str, Any] = {"name": name, "type": sql_type}
        if value is not None:
            p["value"] = str(value).lower() if isinstance(value, bool) else str(value)
        return p

    @staticmethod
    def _rows(res: Dict[str, Any]) -> List[Dict[str, Any]]:
        cols = [c["name"] for c in res.get("manifest", {}).get("schema", {}).get("columns", [])]
        rows = res.get("result", {}).get("data_array", []) or []
        return [dict(zip(cols, row)) for row in rows]

    @staticmethod
    def _affected_rows(res: Dict[str, Any]) -> Optional[int]:
        """DML statements return one row with num_affected_rows as the first column."""
        rows = res.get("result", {}).get("data_array") or []
        try:
            return int(rows[0][0])
        except (IndexError, TypeError, ValueError):
            return None

    async def execute_sql(self, statement: str, parameters: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
        """
        Runs a statement and waits for it to finish. The Statement Execution API answers HTTP 200 even
        when the SQL fails or is still running, so the statement state is checked (and polled) here;
        anything but SUCCEEDED raises DatabricksError rather than being reported as success.
        """
        if not settings.is_databricks_live:
            return {"mode": "SIMULATION", "status": {"state": "SUCCEEDED"}}

        url = f"{self._base}/api/2.0/sql/statements"
        payload: Dict[str, Any] = {
            "warehouse_id": settings.databricks_warehouse_id,
            "statement": statement,
            "wait_timeout": "20s",
            "on_wait_timeout": "CONTINUE",
        }
        if parameters:
            payload["parameters"] = parameters
        headers = await self._auth_headers()
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.post(url, headers=headers, json=payload)
            resp.raise_for_status()
            res = resp.json()

            waited = 0.0
            while res.get("status", {}).get("state") not in STATEMENT_DONE:
                if waited >= STATEMENT_MAX_WAIT_SECONDS:
                    raise DatabricksError(f"statement {res.get('statement_id')} still running after {STATEMENT_MAX_WAIT_SECONDS}s")
                await asyncio.sleep(STATEMENT_POLL_SECONDS)
                waited += STATEMENT_POLL_SECONDS
                poll = await client.get(f"{url}/{res['statement_id']}", headers=headers)
                poll.raise_for_status()
                res = poll.json()

        status = res.get("status", {})
        if status.get("state") != "SUCCEEDED":
            message = status.get("error", {}).get("message") or status.get("state", "UNKNOWN")
            raise DatabricksError(message[:500])
        return res

    # ------------------------------------------------------------ observations

    async def insert_field_observation(self, record: Dict[str, Any]) -> Dict[str, Any]:
        if not settings.is_databricks_live:
            self._sim_observations.insert(0, record)
            return {"mode": "SIMULATION", "stored": record}

        sql = f"""
        INSERT INTO {self._table('bronze_field_observations')} (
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

        res = await self.execute_sql(
            f"DELETE FROM {self._table('bronze_field_observations')} WHERE event_id = :event_id",
            [self._param("event_id", event_id)],
        )
        affected = self._affected_rows(res)
        return True if affected is None else affected > 0

    # -------------------------------------------------------------------- KPIs

    async def get_progress_kpis(self) -> List[Dict[str, Any]]:
        if not settings.is_databricks_live:
            return self._sim_kpis
        res = await self.execute_sql(f"SELECT * FROM {self._table('gold_intervention_kpis')} ORDER BY waitlist_count DESC")
        return self._rows(res)

    async def get_kpi(self, kpi_id: str) -> Optional[Dict[str, Any]]:
        if not settings.is_databricks_live:
            return next((k for k in self._sim_kpis if k["kpi_id"] == kpi_id), None)
        res = await self.execute_sql(
            f"SELECT * FROM {self._table('gold_intervention_kpis')} WHERE kpi_id = :kpi_id",
            [self._param("kpi_id", kpi_id)],
        )
        rows = self._rows(res)
        return rows[0] if rows else None

    async def approve_intervention(self, kpi_id: str, reviewer: str) -> Optional[Dict[str, Any]]:
        """Approves a PENDING_REVIEW proposal. Returns None if missing; raises AlreadyReviewedError otherwise."""
        current = await self.get_kpi(kpi_id)
        if current is None:
            return None
        if current.get("human_review_status") != "PENDING_REVIEW":
            raise AlreadyReviewedError(
                f"KPI {kpi_id} is {current.get('human_review_status')}; only PENDING_REVIEW items can be approved"
            )

        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        if not settings.is_databricks_live:
            current["human_review_status"] = "APPROVED_FOR_SFHOT"
            current["approved_by"] = reviewer
            current["updated_at"] = now_iso
            return current

        # The status condition makes approval safe against two reviewers approving at once.
        res = await self.execute_sql(
            f"UPDATE {self._table('gold_intervention_kpis')} SET human_review_status = 'APPROVED_FOR_SFHOT', "
            f"approved_by = :reviewer, updated_at = CAST(:now AS TIMESTAMP) "
            f"WHERE kpi_id = :kpi_id AND human_review_status = 'PENDING_REVIEW'",
            [self._param("reviewer", reviewer), self._param("now", now_iso), self._param("kpi_id", kpi_id)],
        )
        if self._affected_rows(res) == 0:
            raise AlreadyReviewedError(f"KPI {kpi_id} was reviewed by someone else first")
        return await self.get_kpi(kpi_id)

    async def generate_new_solution_via_ai_query(self, neighborhood: str, focus_area: str) -> Dict[str, Any]:
        """
        Uses Databricks `ai_query()` to propose an intervention grounded in the rows of
        silver_shelter_sites (the model only sees what is in the table). Numeric KPI columns stay NULL:
        the model proposes an action, it does not invent counts. Every proposal starts PENDING_REVIEW.
        """
        new_id = f"kpi_ai_{int(datetime.now(timezone.utc).timestamp())}"
        if not settings.is_databricks_live:
            proposal = {
                "kpi_id": new_id,
                "report_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                "neighborhood": neighborhood,
                "subpopulation": focus_area,
                "sheltered_count": None,
                "unsheltered_est": None,
                "available_beds": None,
                "waitlist_count": None,
                "wow_unsheltered_delta_pct": None,
                "bottleneck_flag": "AI_QUERY_PROPOSAL",
                "ai_generated_action": (
                    f"[Simulation — no model was called] Coordinate evening SFHOT intake in {neighborhood} "
                    f"with bed holds at SoMa RISE (1076 Howard St) for {focus_area} households."
                ),
                "expected_bed_impact": None,
                "human_review_status": "PENDING_REVIEW",
                "approved_by": None,
            }
            self._sim_kpis.insert(0, proposal)
            return {"mode": "SIMULATION", "proposal": proposal}

        endpoint = settings.databricks_llm_endpoint
        if not ENDPOINT_NAME.match(endpoint):
            raise DatabricksError("DATABRICKS_LLM_ENDPOINT is not a valid serving endpoint name")

        instructions = (
            f"You help San Francisco homeless outreach navigators. Using ONLY the shelter rows below, "
            f"propose one concrete, compassionate operational action for the {neighborhood} area "
            f"targeting {focus_area} households, in at most 2 sentences. Name the specific sites you rely on. "
            f"Do not state any number that is not in the rows. A navigator will review it before use."
        )
        sites = self._table("silver_shelter_sites")
        sql = f"""
        INSERT INTO {self._table('gold_intervention_kpis')} (
          kpi_id, report_date, neighborhood, subpopulation, sheltered_count, unsheltered_est,
          available_beds, waitlist_count, wow_unsheltered_delta_pct, bottleneck_flag,
          ai_generated_action, expected_bed_impact, human_review_status, approved_by, updated_at
        )
        SELECT
          :new_id, current_date(), :neighborhood, :focus_area,
          NULL, NULL, NULL, NULL, NULL,
          'AI_QUERY_PROPOSAL',
          ai_query('{endpoint}', CONCAT(:instructions, '\\n\\nShelter rows (silver_shelter_sites):\\n',
                   COALESCE(NULLIF(ctx.site_lines, ''), 'No shelter rows on record.'))),
          NULL, 'PENDING_REVIEW', NULL, current_timestamp()
        FROM (
          SELECT array_join(collect_list(CONCAT_WS(' | ',
            site_name, site_type, neighborhood, address,
            CONCAT('available beds: ', COALESCE(CAST(available_beds AS STRING), 'unknown')),
            CONCAT('waitlist: ', COALESCE(CAST(waitlist_count AS STRING), 'unknown')),
            CONCAT('closure risk: ', COALESCE(CAST(closure_risk_flag AS STRING), 'unknown')),
            COALESCE(access_pathway, ''))), '\\n') AS site_lines
          FROM {sites}
        ) ctx
        """
        p = self._param
        await self.execute_sql(
            sql,
            [p("new_id", new_id), p("neighborhood", neighborhood), p("focus_area", focus_area),
             p("instructions", instructions)],
        )
        created = await self.get_kpi(new_id)
        if created is None:
            raise DatabricksError(f"proposal {new_id} was not written")
        return {"mode": "LIVE_API", "proposal": created}

    # ------------------------------------------------------------------- Genie

    async def ask_genie(self, question: str, user_token: Optional[str] = None) -> Dict[str, Any]:
        """
        Asks the AI/BI Genie space a question. Returns Genie's text answer, the SQL Genie actually
        ran (empty if it ran none) and up to GENIE_MAX_ROWS rows of that query's result.
        With `user_token` (Databricks Apps on-behalf-of-user auth), Genie runs as the signed-in user,
        so Unity Catalog permissions, row filters and column masks apply to that person.
        """
        if not (settings.is_databricks_live and settings.databricks_genie_space_id):
            return {
                "mode": "SIMULATION",
                "question": question,
                "answer": (
                    "Simulation mode: Genie is not configured (set DATABRICKS_HOST, DATABRICKS_TOKEN, "
                    "DATABRICKS_WAREHOUSE_ID and DATABRICKS_GENIE_SPACE_ID in backend/.env). No query was run."
                ),
                "sql_executed": "",
                "columns": [],
                "rows": [],
            }

        space = f"{self._base}/api/2.0/genie/spaces/{settings.databricks_genie_space_id}"
        headers = self._user_headers(user_token) if user_token else await self._auth_headers()
        async with httpx.AsyncClient(timeout=30.0) as client:
            start_resp = await client.post(f"{space}/start-conversation", headers=headers, json={"content": question})
            start_resp.raise_for_status()
            data = start_resp.json()
            conv_id = data["conversation"]["id"]
            msg_id = data["message"]["id"]
            msg_url = f"{space}/conversations/{conv_id}/messages/{msg_id}"

            msg: Dict[str, Any] = {}
            for _ in range(GENIE_MAX_POLLS):
                await asyncio.sleep(1.5)
                poll_resp = await client.get(msg_url, headers=headers)
                poll_resp.raise_for_status()
                msg = poll_resp.json()
                if msg.get("status") in GENIE_DONE:
                    break
            else:
                return {"mode": "LIVE_API", "question": question, "answer": "Genie timed out before answering.",
                        "sql_executed": "", "columns": [], "rows": []}

            if msg.get("status") != "COMPLETED":
                error = (msg.get("error") or {}).get("error") or msg.get("status")
                raise DatabricksError(f"Genie could not answer: {error}")

            attachments = msg.get("attachments") or []
            text_ans = next((a["text"].get("content") for a in attachments if a.get("text")), "")
            query_att = next((a for a in attachments if a.get("query")), None)
            sql_ans = query_att["query"].get("query", "") if query_att else ""
            description = query_att["query"].get("description", "") if query_att else ""

            columns: List[str] = []
            rows: List[List[Any]] = []
            if query_att and query_att.get("attachment_id"):
                res_resp = await client.get(
                    f"{msg_url}/attachments/{query_att['attachment_id']}/query-result", headers=headers
                )
                if res_resp.is_success:
                    statement = res_resp.json().get("statement_response", {})
                    columns = [c["name"] for c in statement.get("manifest", {}).get("schema", {}).get("columns", [])]
                    rows = (statement.get("result", {}).get("data_array") or [])[:GENIE_MAX_ROWS]

        return {
            "mode": "LIVE_API",
            "question": question,
            "answer": text_ans or description or "Genie ran the query below.",
            "sql_executed": sql_ans,
            "columns": columns,
            "rows": rows,
        }


db_service = DatabricksService()
