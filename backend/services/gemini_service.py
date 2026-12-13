import asyncio
import base64
import json
import logging
from typing import Any, Dict, Optional
from google import genai
from google.genai import types
from config import settings

logger = logging.getLogger("uvicorn.error")

NEED_CATEGORIES = [
    "FAMILY_SHELTER",
    "VETERAN_OUTREACH",
    "MEDICAL_TRIAGE",
    "DROP_IN_BED",
    "FOOD_WATER",
    "WARM_CLOTHING_BLANKETS",
    "HYGIENE",
    "BEHAVIORAL_HEALTH",
    "SHELTER_NAVIGATION",
]
URGENCY_LEVELS = ["IMMEDIATE", "SAME_DAY", "ROUTINE"]
GEMINI_TIMEOUT_SECONDS = 30


class GeminiOutreachService:
    """
    Synthesizes structured, human-centered field triage notes from consented field captures
    (Percia watch triggers or phone camera + location) without replacing navigator judgment.
    Falls back to a rule-based note when Gemini is not configured or does not answer.
    """

    def __init__(self) -> None:
        self._client = genai.Client(api_key=settings.gemini_api_key) if settings.is_gemini_live else None

    @staticmethod
    def _fallback(watch_rule: str, neighborhood: str, lat: float, lng: float) -> Dict[str, Any]:
        return {
            "detected_need_category": "SHELTER_NAVIGATION",
            "recommended_aid": ["Shelter bed referral", "Water", "SFHOT check-in"],
            "urgency": "SAME_DAY",
            "field_summary": (
                f"Consented field capture in {neighborhood} ({lat:.3f}, {lng:.3f}): '{watch_rule}'. "
                "Nearest active resources: SoMa RISE Center (1076 Howard St), ECS Sanctuary (123 10th St), "
                "and SFHOT Mobile Dispatch ((628) 652-8000)."
            ),
            "navigator_reflection_prompt": (
                "What immediate barrier (bed availability, family unit size, pet/belongings storage, "
                "or medical acuity) should the outreach navigator verify in person first?"
            ),
            "synthesis_source": "RULE_BASED_FALLBACK",
        }

    async def synthesize_observation(
        self,
        watch_rule: str,
        neighborhood: str,
        lat: float,
        lng: float,
        frame_base64: Optional[str] = None,
    ) -> Dict[str, Any]:
        if not self._client:
            return self._fallback(watch_rule, neighborhood, lat, lng)

        image_note = (
            "A photo is attached, taken WITH the person's consent. Use it only to assess visible material "
            "needs (weather exposure, missing blankets/clothing, visible injury needing first aid, children "
            "present, mobility aids, pets). Do NOT describe faces, identifying features, race, or guess "
            "identity, age, immigration status, or substance use."
            if frame_base64
            else "No photo was provided; rely on the worker's notes only."
        )

        prompt = f"""
        You are assisting a San Francisco homeless outreach navigator (SFHOT / Coordinated Entry).
        The person consented to this field capture at {neighborhood} ({lat}, {lng}).
        Outreach worker's notes / the person's own words: "{watch_rule}"
        {image_note}
        Known nearby SF resources include SoMa RISE (1076 Howard St), ECS Sanctuary (123 10th St),
        Swords to Plowshares (1060 Howard St for veterans), and SFHOT ((628) 652-8000).
        If anything suggests a medical emergency, set urgency to IMMEDIATE and say to call 911.

        Return JSON with:
        - detected_need_category: the single primary need, one of {NEED_CATEGORIES}
        - recommended_aid: list of 1-5 short concrete items/services to bring or refer to
        - urgency: one of {URGENCY_LEVELS}
        - field_summary: 2 concise, respectful sentences summarizing needs and the nearest matching resource.
        - navigator_reflection_prompt: 1 open-ended question the navigator should ASK the person, so the
          person states their own needs rather than the AI assuming them.
        """

        contents: list = [prompt]
        if frame_base64:
            contents.insert(
                0,
                types.Part.from_bytes(data=base64.b64decode(frame_base64), mime_type="image/jpeg"),
            )

        try:
            # The SDK call is blocking: run it in a worker thread so the server keeps serving other requests.
            response = await asyncio.wait_for(
                asyncio.to_thread(
                    self._client.models.generate_content,
                    model=settings.gemini_model,
                    contents=contents,
                    config=types.GenerateContentConfig(response_mime_type="application/json"),
                ),
                timeout=GEMINI_TIMEOUT_SECONDS,
            )
            result = json.loads(response.text)
            if not isinstance(result, dict):
                raise ValueError("Gemini did not return a JSON object")
        except Exception as exc:  # network, quota, timeout or malformed JSON: never lose the capture
            logger.warning("Gemini synthesis failed (%s); using rule-based fallback", type(exc).__name__)
            return self._fallback(watch_rule, neighborhood, lat, lng)

        if result.get("detected_need_category") not in NEED_CATEGORIES:
            result["detected_need_category"] = "SHELTER_NAVIGATION"
        if result.get("urgency") not in URGENCY_LEVELS:
            result["urgency"] = "ROUTINE"
        if not isinstance(result.get("recommended_aid"), list):
            result["recommended_aid"] = []
        result["recommended_aid"] = [str(a)[:80] for a in result["recommended_aid"][:5]]
        for key in ("field_summary", "navigator_reflection_prompt"):
            result[key] = str(result.get(key) or "")[:1000]
        result["synthesis_source"] = "GEMINI"
        return result


gemini_service = GeminiOutreachService()
