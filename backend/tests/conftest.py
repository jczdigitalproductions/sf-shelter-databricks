import os
import sys
from pathlib import Path

# Force simulation before the app's settings load: tests never touch a real workspace.
os.environ["APP_MODE"] = "simulation"
for var in ("DATABRICKS_APP_NAME", "OUTREACH_PAGE_KEY", "PERCIA_WEBHOOK_SECRET", "GEMINI_API_KEY"):
    os.environ[var] = ""

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

import main  # noqa: E402
from config import settings  # noqa: E402
from services.databricks_service import DatabricksService  # noqa: E402


@pytest.fixture
def client(monkeypatch):
    # Fresh in-memory data for every test.
    monkeypatch.setattr(main, "db_service", DatabricksService())
    monkeypatch.setattr(settings, "app_mode", "simulation")
    monkeypatch.setattr(settings, "outreach_page_key", "")
    monkeypatch.setattr(settings, "databricks_app_name", "")
    monkeypatch.setattr(settings, "percia_webhook_secret", "")
    return TestClient(main.app)
