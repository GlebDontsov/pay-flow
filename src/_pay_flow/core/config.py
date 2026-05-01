from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    db_url: str
    rabbitmq_url: str
    gateway_url: str = "http://httpbin.org/status/500"
    gateway_timeout: float = 2.0


settings = Settings()
