"""JSON Metadata Builder for API and dashboard use."""

import json
from pathlib import Path
from typing import List
from src.config import get_project_root
from src.models import Channel
from src.utils.logger import logger


class JSONBuilder:
    """Builds channels.json with complete metadata."""

    def __init__(self):
        self.output_dir = get_project_root() / "output"
        self.output_dir.mkdir(exist_ok=True)

    def build(self, channels: List[Channel]) -> Path:
        """Write channels metadata to JSON file."""
        output_path = self.output_dir / "channels.json"

        data = {
            "total_channels": len(channels),
            "channels": [c.to_dict() for c in channels],
        }

        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)

        logger.info(f"Wrote channel metadata to {output_path}")
        return output_path
