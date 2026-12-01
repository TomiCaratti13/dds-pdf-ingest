from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    MAX_FILE_SIZE: int = Field(default=5 * 1024 * 1024, gt=0)
    MAX_INFLIGHT: int = Field(default=4, gt=0)
    EXTRACT_URL: str = "http://extract:8080"
    DOCUMENTS_URL: str = "http://documents:8000"
    CONSUL_HTTP_ADDR: str = ""
    UPSTREAM_TIMEOUT: float = Field(default=20, gt=0)
    # Patrones de Resiliencia
    MAX_RETRIES: int = Field(default=2, ge=0)
    RETRY_BASE_DELAY: float = Field(default=0.05, ge=0)
    CB_FAILURE_THRESHOLD: int = Field(default=3, gt=0)
    CB_RECOVERY_TIMEOUT: float = Field(default=10.0, gt=0)
    RATE_LIMIT_RPS: float = Field(default=100.0, gt=0)
    RATE_LIMIT_BURST: int = Field(default=100, gt=0)
    CACHE_MAX_SIZE: int = Field(default=128, ge=0)
    CACHE_TTL_SECONDS: float = Field(default=300.0, gt=0)
    model_config = SettingsConfigDict(env_file=".env")


settings = Settings()
