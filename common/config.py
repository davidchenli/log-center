from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from domain.enums import Environment, LogLevel


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    env: Environment = Field(..., min_length=1)
    log_level: LogLevel = Field(default=LogLevel.INFO, min_length=1)

    # GCP
    project_id: str = Field(..., min_length=1)
    main_topic: str = Field(..., min_length=1)
    main_subscription: str = Field(..., min_length=1)
    dlq_subscription: str = Field(..., min_length=1)

    # PubSub
    pubsub_max_messages: int = 500

    def __init__(self):
        super().__init__()
