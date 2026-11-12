"""Configuration loader for Shorts Automation."""
from pathlib import Path
from typing import Any, Dict, Optional
import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings
from loguru import logger


class VoiceStudioConfig(BaseModel):
    base_url: str = "http://localhost:3900"
    api_endpoint: str = "/v1/audio/speech"
    default_voice: str = "bn_female_1"
    fallback_voice: str = "en_female_1"
    response_format: str = "mp3"
    speed: float = 1.0
    timeout_seconds: int = 60

    @property
    def tts_url(self) -> str:
        return f"{self.base_url}{self.api_endpoint}"

    @property
    def voices_url(self) -> str:
        return f"{self.base_url}/v1/audio/voices"