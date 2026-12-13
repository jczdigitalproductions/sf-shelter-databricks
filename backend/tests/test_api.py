import hashlib
import hmac
import json
import logging
import time

import main
from config import settings


CAPTURE = {
    "event_id": "prc_test_01",
    "watch_rule": "family of four needs a shelter bed tonight",
    "telemetry": {"lat": 37.781234, "lng": -122.401298, "neighborhood": "SoMa"},
    "consent": {"given": True, "method": "verbal", "recorded_by": "Team A"},
}


def test_page_is_served(client):
    resp = client.get("/")
    assert resp.status_code == 200
    assert "SF Shelter" in resp.text or "<html" in resp.text.lower()


def test_health_reports_simulation(client):
    body = client.get("/api/health").json()
    assert body["databricks_mode"] == "SIMULATION"
    assert body["genie_mode"] == "SIMULATION"
    assert body["runtime"] == "LOCAL"


def test_capture_without_consent_is_refused(client):
    payload = {**CAPTURE, "consent": {"given": False}}
    assert client.post("/api/webhooks/percia", json=payload).status_code == 403


def test_photo_without_photo_consent_is_refused(client):
    payload = {**CAPTURE, "frame_base64": "aGVsbG8="}
    assert client.post("/api/webhooks/percia", json=payload).status_code == 403


def test_consented_capture_is_stored_with_rounded_location_then_withdrawn(client):
    resp = client.post("/api/webhooks/percia", json=CAPTURE)
    assert resp.status_code == 200
    stored = resp.json()["databricks"]["stored"]
    assert stored["latitude"] == 37.781 and stored["longitude"] == -122.401
    assert stored["frame_url"] == ""

    withdrawn = client.delete("/api/observations/prc_test_01").json()
    assert withdrawn["deleted"] is True
    assert client.delete("/api/observations/prc_test_01").json()["deleted"] is False


def test_approval_only_from_pending_review(client):
    first = client.post("/api/interventions/kpi_2026_fam_01/approve", json={"reviewer": "Dana"})
    assert first.status_code == 200
    assert first.json()["kpi"]["human_review_status"] == "APPROVED_FOR_SFHOT"
    assert first.json()["kpi"]["approved_by"] == "Dana (self-declared)"

    again = client.post("/api/interventions/kpi_2026_fam_01/approve", json={"reviewer": "Dana"})
    assert again.status_code == 409

    assert client.post("/api/interventions/nope/approve", json={}).status_code == 404


def test_forwarded_email_is_ignored_outside_databricks_apps(client):
    resp = client.post(
        "/api/interventions/kpi_2026_vet_03/approve",
        json={"reviewer": "Sam"},
        headers={"X-Forwarded-Email": "spoofed@example.com"},
    )
    assert resp.json()["kpi"]["approved_by"] == "Sam (self-declared)"


def test_forwarded_email_is_the_reviewer_on_databricks_apps(client, monkeypatch):
    monkeypatch.setattr(settings, "databricks_app_name", "sf-shelter-mapper")
    resp = client.post(
        "/api/interventions/kpi_2026_vet_03/approve",
        json={"reviewer": "ignored"},
        headers={"X-Forwarded-Email": "navigator@sf.example"},
    )
    assert resp.json()["kpi"]["approved_by"] == "navigator@sf.example"


def test_ai_proposal_invents_no_numbers_and_waits_for_review(client):
    proposal = client.post("/api/solutions/generate", json={"neighborhood": "SoMa", "focus_area": "Veteran"}).json()["proposal"]
    assert proposal["human_review_status"] == "PENDING_REVIEW"
    for col in ("sheltered_count", "unsheltered_est", "available_beds", "waitlist_count", "expected_bed_impact"):
        assert proposal[col] is None


def test_simulated_genie_claims_no_sql(client):
    body = client.post("/api/genie/ask", json={"question": "Where are open beds?"}).json()
    assert body["mode"] == "SIMULATION"
    assert body["sql_executed"] == ""
    assert body["rows"] == []


def test_page_key_guards_data_routes(client, monkeypatch):
    monkeypatch.setattr(settings, "outreach_page_key", "s3cret")
    for method, path, payload in (
        ("get", "/api/progress/kpis", None),
        ("post", "/api/solutions/generate", {}),
        ("post", "/api/interventions/kpi_2026_fam_01/approve", {}),
        ("post", "/api/genie/ask", {"question": "hi"}),
        ("get", "/api/alerts", None),
    ):
        resp = getattr(client, method)(path, json=payload) if payload is not None else getattr(client, method)(path)
        assert resp.status_code == 401, path
    ok = client.get("/api/progress/kpis", headers={"X-Outreach-Key": "s3cret"})
    assert ok.status_code == 200


def test_rejected_request_does_not_log_its_contents(client, caplog):
    secret_note = "PRIVATE-NOTE-should-never-be-logged"
    with caplog.at_level(logging.WARNING, logger="uvicorn.error"):
        resp = client.post("/api/webhooks/percia", json={"event_id": "bad id!", "watch_rule": secret_note})
    assert resp.status_code == 422
    assert secret_note not in caplog.text
    assert secret_note not in resp.text


def _sign(body: bytes, secret: str, ts: int) -> str:
    mac = hmac.new(secret.encode(), f"{ts}".encode() + b"." + body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={mac}"


def test_percia_signature_is_enforced(client, monkeypatch):
    monkeypatch.setattr(settings, "percia_webhook_secret", "whsec_test")
    event = {"id": "dlv_1", "watchId": "w_1", "type": "goal.met", "goal": "person sleeping in doorway"}
    body = json.dumps(event).encode()

    unsigned = client.post("/api/webhooks/percia", content=body, headers={"Content-Type": "application/json"})
    assert unsigned.status_code == 401

    good = client.post(
        "/api/webhooks/percia",
        content=body,
        headers={"Content-Type": "application/json", "Percia-Signature": _sign(body, "whsec_test", int(time.time()))},
    )
    assert good.status_code == 200 and good.json()["stored_in_databricks"] is False

    stale = client.post(
        "/api/webhooks/percia",
        content=body,
        headers={"Content-Type": "application/json", "Percia-Signature": _sign(body, "whsec_test", int(time.time()) - 3600)},
    )
    assert stale.status_code == 401
    main.percia_alerts.clear()
