"""Self-learning intelligence report generator."""

from datetime import datetime
from pathlib import Path
from typing import Any, Dict
from src.config import get_project_root


class LearningReporter:
    """Generates learning_report.md summarizing newly learned sources and techniques."""

    def __init__(self):
        self.output_dir = get_project_root() / "output"
        self.output_dir.mkdir(exist_ok=True)

    def generate_report(self, learning_results: Dict[str, Any]) -> Path:
        """Write learning_report.md."""
        report_path = self.output_dir / "learning_report.md"

        lines = [
            "# 🧠 Self-Learning Intelligence Report",
            "",
            f"**Timestamp:** {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}",
            "",
            "## 📈 Discovery Summary",
            "",
            f"- **GitHub Queries Executed:** {learning_results.get('queries_run', 0)}",
            f"- **Repositories Analyzed:** {learning_results.get('repos_analyzed', 0)}",
            f"- **Scraper Tools Written:** {len(learning_results.get('scrapers_generated', []))}",
            "",
            "## Auto-Generated Scrapers",
            "",
        ]

        generated = learning_results.get("scrapers_generated", [])
        if generated:
            for name in generated:
                lines.append(f"- `{name}`")
        else:
            lines.append("*No new scraper tools written this cycle.*")

        lines.extend([
            "",
            "## 📂 Analyzed Repositories This Cycle",
            "",
        ])

        repos = learning_results.get("analyzed_repos", [])
        if repos:
            for r in repos:
                lines.append(f"- [{r}](https://github.com/{r})")
        else:
            lines.append("*No new repositories analyzed this cycle.*")

        content = "\n".join(lines)
        with open(report_path, "w", encoding="utf-8") as f:
            f.write(content)

        return report_path
