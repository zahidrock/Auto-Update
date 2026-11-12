"""Video rendering using Creatomate API."""
from __future__ import annotations
import os, json, time, asyncio
from typing import Optional, Dict, Any, List
from dataclasses import dataclass
import httpx
from loguru import logger
from config import get_settings


@dataclass
class RenderResult:
    success: bool
    video_path: str
    video_url: str
    duration: float
    render_id: str
    error: Optional[str] = None


class VideoRenderer:
    def __init__(self):
        self.settings = get_settings()
        self.api_key = self.settings.creatomate.api_key
        self.template_id = self.settings.creatomate.template_id
        self.api_url = "https://api.creatomate.com/v1.1/render"

    async def render_video(self, text, voiceover_path, background_image=None,
                           background_music=None, output_path=None, title="Shorts Video"):
        if not self.api_key or self.api_key == "YOUR_CREATOMATE_API_KEY_HERE":
            raise RuntimeError("Creatomate API key not configured")
        if not self.template_id or self.template_id == "YOUR_TEMPLATE_ID_HERE":
            raise RuntimeError("Creatomate template ID not configured")

        data = {
            "template_id": self.template_id,
            "data": {
                "title": title, "text": text, "voiceover": voiceover_path,
                "background_image": background_image or "",
                "background_music": background_music or "",
                "music_volume": self.settings.background_music.volume,
            },
            "format": self.settings.creatomate.output_format,
            "resolution": self.settings.creatomate.resolution,
            "fps": self.settings.creatomate.fps,
        }

        logger.info(f"Starting video render with template {self.template_id}")
        try:
            async with httpx.AsyncClient(timeout=self.settings.creatomate.timeout_seconds) as client:
                resp = await client.post(
                    self.api_url, json=data,
                    headers={"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}
                )
                if resp.status_code != 200:
                    error_text = resp.text[:500]
                    logger.error(f"Creatomate API error: {resp.status_code} - {error_text}")
                    raise RuntimeError(f"Creatomate render failed: {resp.status_code}")

                result = resp.json()
                render_id = result.get("id", "")
                logger.info(f"Render job submitted: {render_id}")

                if self.settings.creatomate.wait_for_completion:
                    render_result = await self._poll_render_status(render_id, client)
                else:
                    render_result = RenderResult(success=True, video_path="", video_url="",
                                                duration=0, render_id=render_id)

                if render_result.success and render_result.video_url:
                    if not output_path:
                        output_path = os.path.join(
                            self.settings.paths.output_dir,
                            f"video_{render_id}.{self.settings.creatomate.output_format}"
                        )
                    os.makedirs(os.path.dirname(output_path), exist_ok=True)
                    video_resp = await client.get(render_result.video_url, timeout=120)
                    with open(output_path, "wb") as f:
                        f.write(video_resp.content)
                    render_result.video_path = output_path
                    logger.info(f"Video saved: {output_path}")

                return render_result
        except httpx.TimeoutException:
            logger.error("Creatomate render timed out")
            raise RuntimeError("Video render timed out")
        except Exception as e:
            logger.error(f"Video render failed: {e}")
            raise

    async def _poll_render_status(self, render_id, client):
        status_url = f"https://api.creatomate.com/v1.1/render/{render_id}"
        max_attempts = 60
        attempt = 0
        while attempt < max_attempts:
            try:
                resp = await client.get(status_url, headers={"Authorization": f"Bearer {self.api_key}"})
                if resp.status_code != 200:
                    attempt += 1
                    await asyncio.sleep(5)
                    continue
                data = resp.json()
                status = data.get("status", "")
                if status == "succeeded":
                    return RenderResult(success=True, video_path="", video_url=data.get("url", ""),
                                       duration=data.get("duration", 0), render_id=render_id)
                elif status == "failed":
                    error = data.get("error", "Unknown error")
                    logger.error(f"Render failed: {error}")
                    return RenderResult(success=False, video_path="", video_url="",
                                       duration=0, render_id=render_id, error=error)
                attempt += 1
                await asyncio.sleep(5)
            except Exception as e:
                logger.error(f"Poll error: {e}")
                attempt += 1
                await asyncio.sleep(5)
        raise RuntimeError("Render polling timed out")