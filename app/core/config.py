from functools import lru_cache
from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = "development"
    app_name: str = "Tomato Live"
    secret_key: str = "tomato-live-dev-jwt-secret-key-2026-change-in-prod"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_live"
    redis_url: str = "redis://localhost:6379/0"

    @field_validator("database_url", mode="before")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        if isinstance(value, str):
            if value.startswith("postgres://"):
                return "postgresql+asyncpg://" + value[len("postgres://") :]
            if value.startswith("postgresql://"):
                return "postgresql+asyncpg://" + value[len("postgresql://") :]
        return value

    run_embedded_worker: bool = True
    enable_eval_hooks: bool = True

    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    payment_webhook_tolerance_seconds: int = 300

    # Dispatch tuning
    dispatch_search_radius_km: float = 5.0
    dispatch_surge_radius_km: float = 8.0
    dispatch_offer_ttl_seconds: int = 30
    dispatch_max_offers_per_order: int = 15
    dispatch_retry_delay_seconds: float = 2.0
    dispatch_reaper_interval_seconds: float = 1.0
    dispatch_worker_concurrency: int = 4
    rider_offline_after_seconds: int = 60
    default_rider_speed_kmh: float = 24.0
    batch_pickup_radius_km: float = 1.5
    batch_max_detour_km: float = 2.5

    # Rate limiting
    rate_limit_enabled: bool = True
    rate_limit_default_per_minute: int = 600
    rate_limit_location_per_minute: int = 1200

    # Optional LLM provider for AI support
    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"
    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.0-flash"


@lru_cache
def get_settings() -> Settings:
    return Settings()
