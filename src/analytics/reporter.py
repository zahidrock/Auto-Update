"""Run report generator.

Produces human-readable markdown summaries of each collection and validation run.
"""

from datetime import datetime
from pathlib import Path
from typing import Dict, List
from src.config import get_project_root
from src.models import Channel


class Reporter:
    """Generates execution reports in Markdown format."""

    def __init__(self):
        self.output_dir = get_project_root() / "output"
        self.output_dir.mkdir(exist_ok=True)

    def generate_report(
        self,
        total_discovered: int,
        active_channels: List[Channel],
        dead_channels: List[Channel],
        duration_seconds: float,
        sources_summary: Dict[str, int],
    ) -> Path:
        """Write report.md summarizing the run."""
        report_path = self.output_dir / "report.md"

        # Language breakdown
        lang_counts: Dict[str, int] = {}
        for c in active_channels:
            lang_counts[c.language] = lang_counts.get(c.language, 0) + 1

        # Category breakdown
        cat_counts: Dict[str, int] = {}
        for c in active_channels:
            cat_counts[c.category] = cat_counts.get(c.category, 0) + 1

        lines = [
            "# 📺 IPTV AutoBot — Run Report",
            "",
            f"**Execution Timestamp:** {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}",
            f"**Total Run Time:** {duration_seconds:.2f} seconds",
            "",
            "## 📊 Summary",
            "",
            f"- **Total Discovered:** {total_discovered}",
            f"- **Active Channels:** {len(active_channels)}",
            f"- **Dead/Unreachable:** {len(dead_channels)}",
            f"- **DRM/Token Protected:** {sum(1 for c in active_channels if c.drm_type or c.token_expiry or 'token=' in c.url.lower())}",
            f"- **Success Rate:** {(len(active_channels) / total_discovered * 100) if total_discovered else 0:.1f}%",
            "",
            "## 🌐 Channels by Language",
            "",
            "| Language | Active Channels |",
            "|---|---|",
        ]

        for lang, count in sorted(lang_counts.items(), key=lambda x: -x[1]):
            lines.append(f"| {lang.title()} | {count} |")

        lines.extend([
            "",
            "## 🏷️ Channels by Category",
            "",
            "| Category | Active Channels |",
            "|---|---|",
        ])

        for cat, count in sorted(cat_counts.items(), key=lambda x: -x[1]):
            lines.append(f"| {cat.title()} | {count} |")

        lines.extend([
            "",
            "## 📡 Source Reliability",
            "",
            "| Source Name | Working Channels |",
            "|---|---|",
        ])

        for source, count in sorted(sources_summary.items(), key=lambda x: -x[1]):
            lines.append(f"| {source} | {count} |")

        content = "\n".join(lines)
        with open(report_path, "w", encoding="utf-8") as f:
            f.write(content)

        return report_path
