"""Live-mode behaviour of DatabricksService against a fake Statement Execution / Genie API."""
import asyncio
import json

import httpx
import pytest

from config import settings
from services import databricks_service as dbs


class FakeConfig:
    host = "https://dbc-test.cloud.databricks.com"

    def authenticate(self):
        return {"Authorization": "Bearer fake-oauth-token"}


@pytest.fixture
def live(monkeypatch):
    monkeypatch.setattr(settings, "app_mode", "live")
    monkeypatch.setattr(settings, "databricks_host", FakeConfig.host)
    monkeypatch.setattr(settings, "databricks_token", "")
    monkeypatch.setattr(settings, "databricks_client_id", "sp-id")
    monkeypatch.setattr(settings, "databricks_client_secret", "sp-secret")
    monkeypatch.setattr(settings, "databricks_warehouse_id", "wh1")
    monkeypatch.setattr(settings, "databricks_genie_space_id", "space1")
    monkeypatch.setattr(dbs, "STATEMENT_POLL_SECONDS", 0)
    svc = dbs.DatabricksService()
    svc._cfg = FakeConfig()
    return svc


def use_transport(monkeypatch, handler):
    real = httpx.AsyncClient

    def factory(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(handler)
        return real(*args, **kwargs)

    monkeypatch.setattr(dbs.httpx, "AsyncClient", factory)


async def _no_sleep(_seconds):
    return None


def test_service_principal_credentials_make_it_live(live):
    assert settings.is_databricks_live


def test_failed_statement_raises_instead_of_reporting_success(live, monkeypatch):
    def handler(request):
        assert request.headers["Authorization"] == "Bearer fake-oauth-token"
        return httpx.Response(200, json={"statement_id": "s1", "status": {"state": "FAILED", "error": {"message": "TABLE_OR_VIEW_NOT_FOUND"}}})

    use_transport(monkeypatch, handler)
    with pytest.raises(dbs.DatabricksError, match="TABLE_OR_VIEW_NOT_FOUND"):
        asyncio.run(live.execute_sql("SELECT 1"))


def test_running_statement_is_polled_until_it_succeeds(live, monkeypatch):
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        if request.method == "POST":
            return httpx.Response(200, json={"statement_id": "s2", "status": {"state": "PENDING"}})
        state = "RUNNING" if calls["n"] < 3 else "SUCCEEDED"
        return httpx.Response(200, json={"statement_id": "s2", "status": {"state": state}})

    use_transport(monkeypatch, handler)
    res = asyncio.run(live.execute_sql("SELECT 1"))
    assert res["status"]["state"] == "SUCCEEDED" and calls["n"] == 3


def test_live_approval_refuses_already_reviewed(live, monkeypatch):
    def handler(request):
        return httpx.Response(200, json={
            "statement_id": "s3", "status": {"state": "SUCCEEDED"},
            "manifest": {"schema": {"columns": [{"name": "kpi_id"}, {"name": "human_review_status"}]}},
            "result": {"data_array": [["kpi_x", "APPROVED_FOR_SFHOT"]]},
        })

    use_transport(monkeypatch, handler)
    with pytest.raises(dbs.AlreadyReviewedError):
        asyncio.run(live.approve_intervention("kpi_x", "someone"))


def test_ai_proposal_sql_reads_shelter_table_and_writes_null_numbers(live, monkeypatch):
    seen = []

    def handler(request):
        if request.method == "POST":
            seen.append(json.loads(request.content)["statement"])
        return httpx.Response(200, json={
            "statement_id": "s4", "status": {"state": "SUCCEEDED"},
            "manifest": {"schema": {"columns": [{"name": "kpi_id"}, {"name": "human_review_status"}]}},
            "result": {"data_array": [["kpi_ai_1", "PENDING_REVIEW"]]},
        })

    use_transport(monkeypatch, handler)
    asyncio.run(live.generate_new_solution_via_ai_query("SoMa", "Family"))
    insert = seen[0]
    assert "silver_shelter_sites" in insert
    assert "NULL, NULL, NULL, NULL, NULL" in insert
    assert "310" not in insert


def test_genie_returns_only_sql_it_ran_and_its_rows(live, monkeypatch):
    monkeypatch.setattr(dbs.asyncio, "sleep", _no_sleep)

    def handler(request):
        path = request.url.path
        if path.endswith("/start-conversation"):
            return httpx.Response(200, json={"conversation": {"id": "c1"}, "message": {"id": "m1"}})
        if path.endswith("/query-result"):
            return httpx.Response(200, json={"statement_response": {
                "manifest": {"schema": {"columns": [{"name": "site_name"}, {"name": "available_beds"}]}},
                "result": {"data_array": [["SoMa RISE Center", "11"]]},
            }})
        return httpx.Response(200, json={"status": "COMPLETED", "attachments": [
            {"attachment_id": "a1", "query": {"query": "SELECT site_name, available_beds FROM t", "description": "Open beds"}},
        ]})

    use_transport(monkeypatch, handler)
    out = asyncio.run(live.ask_genie("Where are open beds?"))
    assert out["sql_executed"].startswith("SELECT site_name")
    assert out["columns"] == ["site_name", "available_beds"]
    assert out["rows"] == [["SoMa RISE Center", "11"]]


def test_genie_failure_raises(live, monkeypatch):
    monkeypatch.setattr(dbs.asyncio, "sleep", _no_sleep)

    def handler(request):
        if request.url.path.endswith("/start-conversation"):
            return httpx.Response(200, json={"conversation": {"id": "c1"}, "message": {"id": "m1"}})
        return httpx.Response(200, json={"status": "FAILED", "error": {"error": "space not shared with app"}})

    use_transport(monkeypatch, handler)
    with pytest.raises(dbs.DatabricksError, match="space not shared"):
        asyncio.run(live.ask_genie("q"))
