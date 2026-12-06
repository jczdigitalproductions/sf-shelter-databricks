import base64
import hashlib
import hmac
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Tuple
import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field, ValidationError

from config import settings
from services.databricks_service import AlreadyReviewedError, DatabricksError, db_service
from services.gemini_service import gemini_service
from services.percia_service import PerciaError, percia_service

logger = logging.getLogger("uvicorn.error")
CAMERA_ID_PATTERN = re.compile(r"^[A-Za-z0-9_\-]{1,64}$")

app = FastAPI(
    title="SF Shelter & Outreach Mapper — Databricks Backend",
    version="1.0.0",
    description="Tracks SF shelter/PIT progress and generates human-reviewed solutions via Databricks + Percia + Gemini.",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


FRONTEND_HTML = Path(__file__).resolve().parent.parent / "frontend" / "sf_shelter_outreach_mapper.html"
MAX_FRAME_B64_CHARS = 8_000_000  # ~6 MB image; the page compresses to well under this
LOCATION_DECIMALS = 3  # ~110 m: enough to route outreach, coarse enough not to pinpoint a person


class Telemetry(BaseModel):
    lat: float = Field(default=37.7812, ge=-90, le=90)
    lng: float = Field(default=-122.3998, ge=-180, le=180)
    neighborhood: str = Field(default="SoMa", max_length=80)


class Consent(BaseModel):
    """
    Informed consent captured by the outreach worker from the person BEFORE any capture.
    `given` must be true for anything to be processed or stored. A photo additionally
    requires `photo_allowed`. Photos are analyzed in memory and never persisted.
    """
    given: bool = False
    photo_allowed: bool = False
    method: Literal["verbal", "written", "self_submitted"] = "verbal"
    recorded_by: str = Field(default="Outreach Worker", max_length=80)


class PerciaWebhookPayload(BaseModel):
    event_id: str = Field(pattern=r"^[A-Za-z0-9_\-]{1,64}$")
    watch_rule: str = Field(max_length=500)
    confidence: float = Field(default=0.92, ge=0.0, le=1.0)
    frame_base64: Optional[str] = Field(default=None, max_length=MAX_FRAME_B64_CHARS)
    frame_url: Optional[str] = None  # accepted for Percia compatibility; never stored
    telemetry: Telemetry = Telemetry()
    consent: Consent = Consent()


class GenieQueryRequest(BaseModel):
    question: str = Field(min_length=1, max_length=1000)


class GenerateSolutionRequest(BaseModel):
    neighborhood: str = Field(default="Mission / SoMa", max_length=80)
    focus_area: str = Field(default="Family", max_length=40)


class ApproveRequest(BaseModel):
    reviewer: str = Field(default="Outreach Lead", max_length=80)


@app.get("/api/health")
async def health():
    return {
        "status": "ok",
        "databricks_mode": "LIVE_API" if settings.is_databricks_live else "SIMULATION",
        "genie_mode": "LIVE_API" if settings.is_databricks_live and settings.databricks_genie_space_id else "SIMULATION",
        "gemini_mode": "LIVE_API" if settings.is_gemini_live else "SIMULATION",
        "runtime": "DATABRICKS_APPS" if settings.running_on_databricks_apps else "LOCAL",
    }


@app.exception_handler(RequestValidationError)
async def log_validation_error(request: Request, exc: RequestValidationError):
    """
    Logs only which fields were rejected and why (field path + error type), never the request body
    or the submitted values: bodies can hold a person's notes, location or photo.
    """
    problems = [(".".join(map(str, e.get("loc", ()))), e.get("type", "invalid")) for e in exc.errors()]
    logger.warning("422 on %s: %s", request.url.path, problems)
    detail = [{"loc": e.get("loc"), "type": e.get("type"), "msg": e.get("msg")} for e in exc.errors()]
    return JSONResponse(status_code=422, content={"detail": detail})


@app.get("/")
async def serve_frontend():
    """Serves the mapper page so a phone can open it from the same HTTPS origin (e.g. an ngrok URL)."""
    return FileResponse(FRONTEND_HTML)


SIGNATURE_MAX_AGE_SECONDS = 300


def _percia_signature_check(signature: str, body: bytes, secret: str) -> Tuple[bool, str]:
    """
    Verifies Percia's `Percia-Signature: t=<unix>,v1=<hex HMAC-SHA256 of "<t>.<raw body>">`, keyed
    with the full whsec_... secret; rejected if t is more than 5 minutes off. Also accepts the plain
    "<hex>" / "sha256=<hex>" / base64 body-HMAC forms. Returns (ok, reason-if-not-ok).
    """
    key = secret.encode()
    sig = signature.strip()
    parts = dict(p.strip().split("=", 1) for p in sig.split(",") if "=" in p)

    if "t" in parts and ("v1" in parts or "sig" in parts or "s" in parts):
        ts = parts["t"]
        try:
            ts_int = int(ts[:10])  # tolerate millisecond timestamps
        except ValueError:
            return False, f"timestamp t={ts!r} is not a number"
        given = parts.get("v1") or parts.get("sig") or parts.get("s")
        mac = hmac.new(key, ts.encode() + b"." + body, hashlib.sha256).digest()
        if not any(hmac.compare_digest(given, c) for c in (mac.hex(), base64.b64encode(mac).decode())):
            return False, "HMAC mismatch: PERCIA_WEBHOOK_SECRET is not the secret this sender signs with"
        skew = datetime.now(timezone.utc).timestamp() - ts_int
        if abs(skew) > SIGNATURE_MAX_AGE_SECONDS:
            return False, f"secret is correct but the signature is {int(skew)}s old (limit {SIGNATURE_MAX_AGE_SECONDS}s): check the PC clock, or this is a replayed/retried delivery"
        return True, ""

    if sig.lower().startswith("sha256="):
        sig = sig[7:]
    mac = hmac.new(key, body, hashlib.sha256).digest()
    if any(hmac.compare_digest(sig, c) for c in (mac.hex(), base64.b64encode(mac).decode())):
        return True, ""
    return False, "HMAC mismatch: PERCIA_WEBHOOK_SECRET is not the secret this sender signs with"


def _describe_signature(sig: str) -> str:
    """Shape of a signature for debugging (e.g. 't=<10 digits>,v1=<64 hex>'), without the value itself."""
    sig = re.sub(r"\b\d{10,13}\b", lambda m: f"<{len(m.group())} digits>", sig)
    sig = re.sub(r"[0-9a-fA-F]{32,}", lambda m: f"<{len(m.group())} hex>", sig)
    return re.sub(r"[A-Za-z0-9+/]{30,}={0,2}", lambda m: f"<{len(m.group())} base64>", sig)


async def _authorize(request: Request, allow_percia: bool = False) -> str:
    """
    Two independent credentials:
      - Percia webhooks: `Percia-Signature`, verified with PERCIA_WEBHOOK_SECRET (the whsec_... value,
        which must never be put in the page).
      - Our web page: `X-Outreach-Key` header, compared with OUTREACH_PAGE_KEY (open when empty).
    Returns "percia" when a Percia signature verified, else "page".
    """
    signature = request.headers.get("percia-signature")
    if allow_percia and signature:
        secret = settings.percia_webhook_secret
        if not secret:
            return "percia-unverified"
        ok, reason = _percia_signature_check(signature, await request.body(), secret)
        if ok:
            return "percia"
        logger.warning(
            "401 on %s: %s (signature format: %s; PERCIA_WEBHOOK_SECRET ends ...%s)",
            request.url.path, reason, _describe_signature(signature), secret[-4:],
        )
        raise HTTPException(status_code=401, detail=f"Percia signature rejected: {reason}")

    page_key = settings.outreach_page_key
    provided = request.headers.get("x-outreach-key") or ""
    if not page_key or hmac.compare_digest(provided, page_key):
        return "page"
    logger.warning("401 on %s: missing/wrong X-Outreach-Key (OUTREACH_PAGE_KEY is set)", request.url.path)
    raise HTTPException(status_code=401, detail="Page key rejected: set OUTREACH_PAGE_KEY in the page to match backend/.env")


class PerciaNativeEvent(BaseModel):
    """Percia's own webhook format (e.g. type 'goal.met'). Carries no location, image, or consent."""
    id: str = Field(max_length=128)
    watchId: str = Field(max_length=128)
    type: str = Field(max_length=64)
    goal: str = Field(default="", max_length=1000)
    reason: Optional[str] = Field(default=None, max_length=2000)
    confidence: Optional[float] = None
    at: Optional[str] = None
    occurrenceId: Optional[str] = None
    eventId: Optional[str] = None


MAX_ALERTS = 50
percia_alerts: List[Dict[str, Any]] = []  # in-memory only; never written to Databricks


def _is_percia_test(evt: PerciaNativeEvent) -> bool:
    return evt.watchId == "test" or evt.goal.lower().startswith("percia test")


@app.post("/api/webhooks/percia")
async def ingest_percia_webhook(request: Request):
    caller = await _authorize(request, allow_percia=True)
    try:
        body = await request.json()
    except ValueError:
        raise HTTPException(status_code=400, detail="Body must be JSON")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Body must be a JSON object")

    if "watchId" in body:
        # Automated Percia detection: alert a worker, but record nothing about the person (no consent).
        if settings.percia_webhook_secret and caller != "percia":
            raise HTTPException(status_code=401, detail="Percia events must carry a valid Percia-Signature")
        evt = _validate(PerciaNativeEvent, body)
        if _is_percia_test(evt):
            logger.info("Percia test event %s acknowledged", evt.id)
            return {"ok": True, "kind": "percia_test", "id": evt.id}
        alert = {
            "id": evt.id,
            "watch_id": evt.watchId,
            "type": evt.type,
            "goal": evt.goal,
            "reason": evt.reason or "",
            "confidence": evt.confidence,
            "at": evt.at or datetime.now(timezone.utc).isoformat(),
        }
        if not any(a["id"] == alert["id"] for a in percia_alerts):  # webhooks may retry
            percia_alerts.insert(0, alert)
            del percia_alerts[MAX_ALERTS:]
            logger.info("Percia alert from watch %s: %s", evt.watchId, evt.goal)
        return {"ok": True, "kind": "percia_alert", "stored_in_databricks": False, "alert": alert}

    # Phone / field-worker capture (consent-gated).
    return await _process_consented_capture(_validate(PerciaWebhookPayload, body))


def _validate(model, body: Dict[str, Any]):
    try:
        return model.model_validate(body)
    except ValidationError as exc:
        raise RequestValidationError(exc.errors()) from exc


def _camera_id(camera_id: str) -> str:
    if not CAMERA_ID_PATTERN.match(camera_id):
        raise HTTPException(status_code=400, detail="Invalid camera id")
    return camera_id


async def _percia_call(coro):
    if not settings.percia_api_key:
        raise HTTPException(status_code=503, detail="PERCIA_API_KEY is not set in backend/.env")
    try:
        return await coro
    except PerciaError as exc:
        logger.warning(exc.detail)
        raise HTTPException(status_code=502 if exc.status >= 500 else exc.status, detail=exc.detail)


# Live camera viewing is gated by the same secret as the webhook: a live street view must not be
# public to anyone holding the ngrok URL.
@app.get("/api/percia/cameras")
async def percia_cameras(request: Request):
    await _authorize(request)
    return {"cameras": await _percia_call(percia_service.list_cameras())}


@app.post("/api/percia/cameras/{camera_id}/live")
async def percia_live(camera_id: str, request: Request):
    await _authorize(request)
    return await _percia_call(percia_service.start_live_view(_camera_id(camera_id)))


@app.post("/api/percia/cameras/{camera_id}/whep")
async def percia_whep(camera_id: str, request: Request):
    """Browser sends its WebRTC SDP offer; returns Percia's SDP answer (WHEP signaling proxy)."""
    await _authorize(request)
    offer = (await request.body())[:65536].decode("utf-8", errors="replace")
    if not offer.startswith("v=0"):
        raise HTTPException(status_code=400, detail="Body must be an SDP offer (application/sdp)")
    answer = await _percia_call(percia_service.whep_exchange(_camera_id(camera_id), offer))
    return Response(content=answer, status_code=201, media_type="application/sdp")


@app.get("/api/percia/cameras/{camera_id}/thumbnail")
async def percia_thumbnail(camera_id: str, request: Request):
    await _authorize(request)
    data, ctype = await _percia_call(percia_service.get_thumbnail(_camera_id(camera_id)))
    return Response(content=data, media_type=ctype, headers={"Cache-Control": "private, no-store"})


@app.get("/api/alerts")
async def list_percia_alerts(request: Request):
    """Recent Percia alerts for the page to show workers ('possible need — go ask')."""
    await _authorize(request)
    return {"alerts": percia_alerts}


async def _process_consented_capture(payload: PerciaWebhookPayload):
    # Consent gate: nothing is sent to Gemini or Databricks without the person's consent.
    if not payload.consent.given:
        raise HTTPException(
            status_code=403,
            detail="Consent required: the person must agree before their needs or location are recorded.",
        )
    if payload.frame_base64 and not payload.consent.photo_allowed:
        raise HTTPException(
            status_code=403,
            detail="Photo consent required: remove the photo or record that the person allowed it.",
        )

    lat = round(payload.telemetry.lat, LOCATION_DECIMALS)
    lng = round(payload.telemetry.lng, LOCATION_DECIMALS)

    synthesis = await gemini_service.synthesize_observation(
        watch_rule=payload.watch_rule,
        neighborhood=payload.telemetry.neighborhood,
        lat=lat,
        lng=lng,
        frame_base64=payload.frame_base64,
    )

    record = {
        "event_id": payload.event_id,
        "captured_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "neighborhood": payload.telemetry.neighborhood,
        "latitude": lat,
        "longitude": lng,
        "percia_watch_rule": payload.watch_rule,
        "percia_confidence": payload.confidence,
        "detected_need_category": synthesis["detected_need_category"],
        "recommended_aid": ", ".join(synthesis.get("recommended_aid", [])),
        "urgency": synthesis.get("urgency", "ROUTINE"),
        "field_summary": synthesis["field_summary"],
        "navigator_reflection_prompt": synthesis["navigator_reflection_prompt"],
        "frame_url": "",  # images are analyzed in memory only and never stored
        "photo_analyzed": bool(payload.frame_base64),
        "consent_given": True,
        "consent_method": payload.consent.method,
        "consent_recorded_by": payload.consent.recorded_by,
    }
    stored = await _databricks_call(db_service.insert_field_observation(record))
    return {"ok": True, "databricks": stored}


async def _databricks_call(coro):
    """Turns a failed Databricks statement or API call into a clear 502 instead of a false success."""
    try:
        return await coro
    except DatabricksError as exc:
        logger.warning("Databricks call failed: %s", exc)
        raise HTTPException(status_code=502, detail=f"Databricks error: {exc}")
    except httpx.HTTPError as exc:
        logger.warning("Databricks unreachable: %s", type(exc).__name__)
        raise HTTPException(status_code=502, detail="Databricks is unreachable right now")


@app.delete("/api/observations/{event_id}")
async def withdraw_consent(event_id: str, request: Request):
    """Consent can be withdrawn at any time: permanently removes the person's observation."""
    await _authorize(request)
    deleted = await _databricks_call(db_service.delete_field_observation(event_id))
    return {"ok": True, "deleted": deleted, "event_id": event_id}


@app.get("/api/progress/kpis")
async def list_progress_kpis(request: Request):
    await _authorize(request)
    items = await _databricks_call(db_service.get_progress_kpis())
    return {
        "mode": "LIVE_API" if settings.is_databricks_live else "SIMULATION",
        "count": len(items),
        "kpis": items,
    }


@app.post("/api/solutions/generate")
async def generate_solution(req: GenerateSolutionRequest, request: Request):
    await _authorize(request)
    return await _databricks_call(db_service.generate_new_solution_via_ai_query(
        neighborhood=req.neighborhood,
        focus_area=req.focus_area,
    ))


@app.post("/api/interventions/{kpi_id}/approve")
async def approve_intervention(kpi_id: str, req: ApproveRequest, request: Request):
    """Navigator sign-off. Only PENDING_REVIEW proposals can be approved (409 otherwise)."""
    await _authorize(request)
    try:
        updated = await _databricks_call(db_service.approve_intervention(kpi_id=kpi_id, reviewer=_reviewer(request, req)))
    except AlreadyReviewedError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    if not updated:
        raise HTTPException(status_code=404, detail=f"KPI {kpi_id} not found")
    return {"ok": True, "kpi": updated}


@app.post("/api/genie/ask")
async def ask_genie(req: GenieQueryRequest, request: Request):
    await _authorize(request)
    user_token = None
    if settings.running_on_databricks_apps and settings.databricks_genie_on_behalf_of_user:
        user_token = request.headers.get("x-forwarded-access-token")
    return await _databricks_call(db_service.ask_genie(question=req.question, user_token=user_token))


def _reviewer(request: Request, req: ApproveRequest) -> str:
    """
    Who approved. On Databricks Apps the platform signs the user in and forwards their identity, so
    approved_by is the real account. Running locally there is no sign-in, so the name typed on the
    page is recorded and marked as self-declared.
    """
    # Only trust the header behind the Databricks Apps proxy: anywhere else a caller could send it.
    email = request.headers.get("x-forwarded-email") if settings.running_on_databricks_apps else None
    if email:
        return email[:200]
    return f"{req.reviewer[:80]} (self-declared)"
