"""Application configuration using pydantic-settings.

Reads from environment variables (injected by Docker Compose or .env file).
Each site uses the same config structure but different env var values.
"""

import os

from pydantic_settings import BaseSettings


class DatabaseSettings(BaseSettings):
    """MySQL database connection settings."""

    host: str = "localhost"
    port: int = 3306
    user: str = "root"
    password: str = ""
    database: str = "distributed_db"

    @property
    def url(self) -> str:
        """Async SQLAlchemy connection URL for aiomysql."""
        return (
            f"mysql+aiomysql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )

    @property
    def sync_url(self) -> str:
        """Synchronous SQLAlchemy connection URL for pymysql (used in scripts)."""
        return (
            f"mysql+pymysql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )

    model_config = {"env_prefix": "MYSQL_"}


class AppSettings(BaseSettings):
    """Application-level settings."""

    site_name: str = "unknown"
    site_port: int = 8000
    log_level: str = "INFO"
    default_num_buckets: int = 8

    # URLs for inter-site communication
    site1_url: str = "http://localhost:8001"
    site2_url: str = "http://localhost:8002"
    coordinator_url: str = "http://localhost:8000"

    model_config = {"env_prefix": ""}


def get_db_settings() -> DatabaseSettings:
    """Create database settings from environment variables."""
    return DatabaseSettings(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DATABASE", "distributed_db"),
    )


def get_app_settings() -> AppSettings:
    """Create application settings from environment variables."""
    return AppSettings()
