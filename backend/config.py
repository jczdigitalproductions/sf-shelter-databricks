from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Read from environment variables (and backend/.env when running locally).

    On Databricks Apps, DATABRICKS_HOST, DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET are injected
    for the app's service principal, and app.yaml maps the SQL warehouse, Genie space, serving endpoint
    and Gemini secret resources to the variables below with `valueFrom`. Locally, use a personal access
    token (DATABRICKS_TOKEN) instead.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_mode: str = "auto"

    databricks_host: str = ""
    databricks_token: str = ""          # local development only (personal access token)
    databricks_client_id: str = ""      # set automatically on Databricks Apps (service principal)
    databricks_client_secret: str = ""  # set automatically on Databricks Apps (service principal)
    databricks_warehouse_id: str = ""
    databricks_genie_space_id: str = ""
    databricks_genie_on_behalf_of_user: bool = False  # Apps: ask Genie as the signed-in user
    databricks_catalog: str = "sapiens_sf"
    databricks_schema: str = "homelessness"
    databricks_llm_endpoint: str = "databricks-meta-llama-3-3-70b-instruct"  # used by ai_query()

    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.5-flash"

    percia_api_key: str = ""
    percia_webhook_secret: str = ""   # whsec_... from Percia: verifies Percia-Signature only
    outreach_page_key: str = ""       # shared key the web page sends (X-Outreach-Key); empty = open
    percia_api_base: str = "https://playground.percia.ai"
    google_maps_api_key: str = ""

    databricks_app_name: str = ""  # set automatically by the Databricks Apps runtime

    @property
    def running_on_databricks_apps(self) -> bool:
        return bool(self.databricks_app_name)

    @property
    def has_databricks_credentials(self) -> bool:
        return bool(self.databricks_token or (self.databricks_client_id and self.databricks_client_secret))

    @property
    def is_databricks_live(self) -> bool:
        if self.app_mode == "simulation":
            return False
        return bool(self.databricks_host and self.has_databricks_credentials and self.databricks_warehouse_id)

    @property
    def is_gemini_live(self) -> bool:
        if self.app_mode == "simulation":
            return False
        return bool(self.gemini_api_key)


settings = Settings()
