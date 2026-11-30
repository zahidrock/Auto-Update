"""
Evolver Module - Polymorphic AI Code Generator & Refactorer
Generates new scripts and optimizes existing code using AI.
"""
import json
import logging
import asyncio
import re
from typing import Optional, Dict, Any, List

from . import config
from .database import Database

logger = logging.getLogger(__name__)


class CodeEvolver:
    """AI-driven code generator that creates new scripts from patterns."""

    def __init__(self, db: Database):
        self.db = db
        self.pattern_weight_cache: Dict[str, float] = {}

    def analyze_pattern(self, code: str) -> Dict[str, Any]:
        """Analyze code patterns to generate optimized versions."""
        # Count loop structures
        loops = len(re.findall(r"for\s+.*in", code))
        conditions = len(re.findall(r"if\s+.*:", code))
        return {
            "loop_count": loops,
            "condition_count": conditions,
            "has_async": "async def" in code,
            "has_aiohttp": "aiohttp" in code,
            "has_m3u8": ".m3u8" in code or "#EXT" in code,
            "has_drm": bool(re.search(r"drm|token|crypto", code, re.IGNORECASE)),
            "complexity_score": loops * 2 + conditions,
        }

    def generate_from_pattern(self, template: str, category: str, variations: int = 3) -> List[Dict[str, str]]:
        """Generate multiple script variations from a template."""
        generated = []
        for i in range(variations):
            variation = self._create_variation(template, category, i)
            generated.append({
                "filename": f"auto_gen_{category}_{i}.py",
                "code": variation,
                "category": category,
                "variation": i + 1
            })
        return generated

    def _create_variation(self, template: str, category: str, idx: int) -> str:
        """Create a single code variation with slight modifications."""
        # Replace keywords based on idx to create different script logic
        modifications = {
            0: ("HTTP", "HEVC", "8K"),
            1: ("HTTPS", "FHD", "1080p"),
            2: ("SOCKS5", "4K", "UltraHD"),
        }
        prefix = modifications.get(idx, ("HTTP",))[0]

        # Simple variation logic
        variation = template.replace("[CATEGORY]", category)
        variation = variation.replace("[QUALITY]", modifications.get(idx, ["720p"])[1])
        variation = variation.replace("[PROTOCOL]", modifications.get(idx, [""])[0])
        
        return variation

    def evolve_script(self, filename: str, category: str) -> Optional[Dict]:
        """Generate a new evolved version of an existing script."""
        with open(f"generated_scripts/{filename}", "r", encoding="utf-8", errors="ignore") as f:
            template = f.read()

        analyzed = self.analyze_pattern(template)
        generated = self.generate_from_pattern(template, category, variations=1)
        
        if generated:
            new_script = generated[0]["code"]
            return {
                "filename": generated[0]["filename"],
                "code": new_script,
                "analysis": analyzed,
                "category": category
            }
        return None
