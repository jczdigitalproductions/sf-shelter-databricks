from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    app_mode: str = "auto"

    databricks_host: str = ""
    databricks_token: str = ""
    databricks_warehouse_id: str = ""
    databricks_genie_space_id: str = ""
    databricks_catalog: str = "sapiens_sf"
    databricks_schema: str = "homelessness"

    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.5-flash"

    percia_api_key: str = ""
    percia_webhook_secret: str = ""   # whsec_... from Percia: verifies Percia-Signature only
    outreach_page_key: str = ""       # shared key the web page sends (X-Outreach-Key); empty = open
    percia_api_base: str = "https://playground.percia.ai"
    google_maps_api_key: str = ""

    class Config:
        env_file = ".env"
        extra = "ignore"

    @property
    def is_databricks_live(self) -> bool:
        if self.app_mode == "simulation":
            return False
        return bool(self.databricks_host and self.databricks_token and self.databricks_warehouse_id)

    @property
    def is_gemini_live(self) -> bool:
        if self.app_mode == "simulation":
            return False
        return bool(self.gemini_api_key)


settings = Settings()
