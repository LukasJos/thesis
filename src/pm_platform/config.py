"""Application configuration loaded via pydantic-settings and environment variables."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
import tempfile
from typing import Literal

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for collector, pipeline, and API services."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: Literal["dev", "prod", "test"] = "dev"
    log_level: str = "INFO"

    # PostgreSQL 16
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "pm_platform"
    postgres_user: str = "pm_user"
    postgres_password: SecretStr = SecretStr("change_me_local_dev")

    # Filesystem paths
    data_dir: Path = Path("data")
    config_dir: Path = Path("config")
    dagster_home: Path = Path("dagster_home")

    # Async REST collector
    poll_interval_sec: int = 30
    flush_interval_sec: int = 300
    collector_heartbeat_path: Path = Field(
        default_factory=lambda: Path(tempfile.gettempdir()) / "pm_collector_heartbeat"
    )

    # External API credentials
    polymarket_api_key: SecretStr | None = None
    polymarket_api_secret: SecretStr | None = None
    polymarket_api_passphrase: SecretStr | None = None
    kalshi_api_key_id: str | None = None
    kalshi_private_key_path: Path | None = None
    fred_api_key: SecretStr | None = None

    @model_validator(mode="after")
    def validate_prod_postgres_password(self) -> Settings:
        """Reject the default development PostgreSQL password in production."""
        if self.app_env == "prod" and self.postgres_password.get_secret_value() in {
            "",
            "change_me_local_dev",
        }:
            raise ValueError(
                "POSTGRES_PASSWORD must be set to a strong non-default value when APP_ENV=prod"
            )
        return self

    @property
    def postgres_dsn(self) -> str:
        """Return a SQLAlchemy/psycopg3 PostgreSQL connection URI."""
        password = self.postgres_password.get_secret_value()
        return (
            f"postgresql+psycopg://{self.postgres_user}:{password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def bronze_dir(self) -> Path:
        """Directory for raw append/compacted Bronze Parquet partitions."""
        return self.data_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        """Directory for normalized Silver Parquet tables."""
        return self.data_dir / "silver"

    @property
    def gold_dir(self) -> Path:
        """Directory for analytical Gold Parquet datasets."""
        return self.data_dir / "gold"

    @property
    def snapshots_dir(self) -> Path:
        """Directory for frozen reproducible experiment snapshots."""
        return self.data_dir / "snapshots"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings instance."""
    return Settings()
