from typing import Any, Dict, List, Tuple
import httpx
from config import settings


class PerciaError(Exception):
    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


class PerciaService:
    """
    Server-side proxy to the Percia REST API, so the pk_live API key never reaches the browser.
    Needs an API key with scopes cameras:read + events:read.
    """

    @property
    def _headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {settings.percia_api_key}"}

    def _url(self, path: str) -> str:
        return f"{settings.percia_api_base.rstrip('/')}{path}"

    @staticmethod
    def _raise_for(resp: httpx.Response, what: str) -> None:
        if resp.is_success:
            return
        hint = {
            401: "PERCIA_API_KEY is missing or invalid",
            403: "PERCIA_API_KEY lacks scope (needs cameras:read and events:read)",
            404: "camera not found, not yours, or it has never sent video",
            503: "Percia live view is unavailable right now",
        }.get(resp.status_code, resp.text[:200])
        raise PerciaError(resp.status_code, f"Percia {what} failed ({resp.status_code}): {hint}")

    async def list_cameras(self) -> List[Dict[str, Any]]:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(self._url("/api/cameras"), headers=self._headers)
        self._raise_for(resp, "camera list")
        data = resp.json()
        cams = data if isinstance(data, list) else data.get("cameras", data.get("items", []))
        keep = ("id", "name", "kind", "status", "lastSeenAt", "watchCount")
        return [{k: c.get(k) for k in keep} for c in cams]

    async def start_live_view(self, camera_id: str) -> Dict[str, Any]:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(self._url(f"/api/cameras/{camera_id}/live"), headers=self._headers)
        self._raise_for(resp, "live view")
        return resp.json()  # {whepUrl, token, expiresAt}

    async def whep_exchange(self, camera_id: str, offer_sdp: str) -> str:
        """
        Does the WHEP SDP offer/answer server-side (Percia's media server sends no CORS headers for
        third-party origins). Only signaling passes through here; video flows directly to the browser.
        """
        live = await self.start_live_view(camera_id)
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                live["whepUrl"],
                content=offer_sdp,
                headers={"Authorization": f"Bearer {live['token']}", "Content-Type": "application/sdp"},
            )
        self._raise_for(resp, "WHEP negotiation")
        return resp.text

    async def get_thumbnail(self, camera_id: str) -> Tuple[bytes, str]:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(self._url(f"/api/cameras/{camera_id}/thumbnail"), headers=self._headers)
        self._raise_for(resp, "snapshot")
        return resp.content, resp.headers.get("content-type", "image/jpeg")


percia_service = PerciaService()
