"""Script writer using OpenAI to create engaging Shorts scripts."""
from __future__ import annotations

import json
import logging
from typing import Optional, Dict, Any, List
from dataclasses import dataclass

import openai
from openai import AsyncOpenAI
from loguru import logger

from config import get_settings


@dataclass
class ShortScript:
    """Container for generated Shorts script."""
    title: str
    description: str
    script: str
    duration_estimate: int  # seconds
    language: str
    key_points: List[str]
    hashtags: List[str]


class ScriptWriter:
    """Generates engaging Shorts scripts from content using GPT-4o-mini."""
    
    def __init__(self):
        self.settings = get_settings()
        self.client = AsyncOpenAI(
            api_key=self.settings.openai.api_key
        )
    
    async def generate_script(
        self,
        source_content: str,
        topic: str = "",
        language: str = "bilingual",
        target_duration: int = 45,
        tone: str = "engaging"
    ) -> ShortScript:
        """Generate a Shorts script from source content."""
        
        # Truncate source content
        source_content = source_content[:4000]
        
        # Build prompt
        prompt = self._build_prompt(
            source_content, topic, language, target_duration, tone
        )
        
        try:
            response = await self.client.chat.completions.create(
                model=self.settings.openai.model,
                messages=[
                    {"role": "system", "content": self._system_prompt()},
                    {"role": "user", "content": prompt}
                ],
                temperature=self.settings.openai.temperature,
                max_tokens=self.settings.openai.max_tokens,
                response_format={"type": "json_object"}
            )
            
            data = json.loads(response.choices[0].message.content)
            
            return ShortScript(
                title=data.get("title", "Untitled Short"),
                description=data.get("description", ""),
                script=data.get("script", ""),
                duration_estimate=data.get("duration_estimate", target_duration),
                language=data.get("language", language),
                key_points=data.get("key_points", []),
                hashtags=data.get("hashtags", [])
            )
            
        except Exception as e:
            logger.error(f"Script generation failed: {e}")
            # Fallback to simple script
            return self._fallback_script(source_content, topic, language)
    
    def _system_prompt(self) -> str:
        return """You are an expert content creator for YouTube Shorts and Facebook Reels.
You create viral, engaging 30-60 second videos with:
- Strong hooks (first 3 seconds)
- Clear, concise messaging
- Emotional connection
- Call to action
- Support for Bengali, English, or mixed language content

You ALWAYS respond with valid JSON containing:
{
  "title": "catchy title",
  "description": "engaging description with emojis",
  "script": "the actual spoken script (30-60 seconds when spoken)",
  "duration_estimate": 45,
  "language": "bengali|english|bilingual",
  "key_points": ["point1", "point2", "point3"],
  "hashtags": ["#shorts", "#viral", "#bengali"]
}"""
    
    def _build_prompt(
        self,
        content: str,
        topic: str,
        language: str,
        duration: int,
        tone: str
    ) -> str:
        return f"""Create a {duration}-second YouTube Shorts script based on this content:

Topic: {topic}
Language: {language}
Tone: {tone}

Source Content:
{content}

Requirements:
1. Hook in first 3 seconds (surprising fact, question, or bold statement)
2. 3-5 key points delivered quickly
3. Strong call to action at the end
4. Script should be natural when spoken aloud
5. Include emojis in description for social media appeal
6. Add 5-10 relevant hashtags

Return ONLY valid JSON."""
    
    def _fallback_script(
        self,
        content: str,
        topic: str,
        language: str
    ) -> ShortScript:
        """Fallback script when AI generation fails."""
        # Extract first few sentences
        sentences = content.split(". ")[:3]
        simple_script = ". ".join(sentences)
        
        return ShortScript(
            title=f"Fact about {topic}" if topic else "Interesting Fact",
            description=f"Did you know? {simple_script[:100]}... #shorts #viral",
            script=simple_script,
            duration_estimate=30,
            language=language,
            key_points=[s.strip() for s in sentences if s.strip()],
            hashtags=["#shorts", "#viral", "#facts", "#reels"]
        )


async def generate_short_script(
    source_content: str,
    topic: str = "",
    language: str = "bilingual",
    target_duration: int = 45
) -> ShortScript:
    """Convenience function to generate a script."""
    writer = ScriptWriter()
    return await writer.generate_script(
        source_content=source_content,
        topic=topic,
        language=language,
        target_duration=target_duration
    )