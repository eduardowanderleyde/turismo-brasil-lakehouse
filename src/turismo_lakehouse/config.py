"""Configuracoes centralizadas do Lakehouse via variaveis de ambiente."""

from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    storage_mode: Literal["local", "s3"] = "local"
    local_data_dir: Path = Path("./data")

    s3_endpoint_url: str = "http://localhost:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin123"
    s3_bucket: str = "turismo-lakehouse"


def get_settings() -> Settings:
    """Retorna instancia atualizada das configuracoes."""
    return Settings()
