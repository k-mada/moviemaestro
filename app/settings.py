from functools import lru_cache

from pydantic import HttpUrl, TypeAdapter, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_HTTP_URL = TypeAdapter(HttpUrl)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    supabase_url: str
    supabase_service_role_key: str
    worker_shared_secret: str
    bpdiscord_url: str | None = None

    @field_validator("bpdiscord_url", mode="before")
    @classmethod
    def _blank_is_unset_else_http_url(cls, raw: object) -> object:
        # A bad URL must fail at startup, not after a whole refresh's scraping.
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return None
        _HTTP_URL.validate_python(raw)
        return raw


@lru_cache
def get_settings() -> Settings:
    return Settings()
