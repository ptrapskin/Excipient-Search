"""Application configuration."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables when present."""

    model_config = SettingsConfigDict(
        env_prefix="EXCIPIENT_SEARCH_",
        case_sensitive=False,
    )

    app_name: str = "Excipient Search"
    debug: bool = False
    database_url: str | None = None
    dailymed_base_url: str = "https://dailymed.nlm.nih.gov/dailymed/services/v2"
    rxnorm_base_url: str = "https://rxnav.nlm.nih.gov/REST"
    http_timeout_seconds: float = 20.0
    http_retries: int = 2
    # Vercel stops functions at 60s; stop fetching labels in time to still return a page.
    search_time_budget_seconds: float = 45.0
    # Offline all-forms product index built by excipient_finder; searched before the live API.
    product_index_path: Path | None = None
    cache_ttl_seconds: int = 60 * 60 * 24
    rxnorm_suggestion_limit: int = 8
    rxnorm_candidate_limit: int = 16
    log_level: str = "INFO"
    secret_key: str = Field(default="development-secret-key", repr=False)
    cognito_api_key: str | None = Field(default=None, repr=False)
    cognito_donation_form_id: str = "38"

    @property
    def project_root(self) -> Path:
        """Return the repository root."""

        return Path(__file__).resolve().parent.parent

    @property
    def data_dir(self) -> Path:
        """Return the directory holding the app's SQLite databases."""

        return self.project_root / "data"

    @property
    def excipients_db_path(self) -> Path:
        """Return the offline excipients database built by excipient_finder."""

        return self.data_dir / "excipients.db"

    @property
    def resolved_product_index_path(self) -> Path:
        """Return the product index path, defaulting to the data directory."""

        return self.product_index_path or self.data_dir / "product_index.db"

    @property
    def sqlite_path(self) -> Path:
        """Return the default SQLite file path."""

        return self.data_dir / "excipient_search.db"

    @property
    def resolved_database_url(self) -> str:
        """Return the configured database URL, defaulting to local SQLite."""

        if self.database_url:
            return self.database_url
        return f"sqlite:///{self.sqlite_path.as_posix()}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached settings instance."""

    return Settings()
