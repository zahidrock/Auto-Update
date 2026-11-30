"""
Git Sync Module - Auto GitHub Commit & Push
Handles automatic commits and pushes to zahidrock/Auto-Update repository.
"""
import subprocess
import json
import os
import time
import logging
from datetime import datetime
from pathlib import Path
from typing import Optional, Dict, Any

from . import config
from .database import Database

logger = logging.getLogger(__name__)


class GitSync:
    """Manages automatic Git commits and pushes to the remote repository."""

    def __init__(self, db: Database):
        self.db = db
        self.repo_path = Path(config.BASE_DIR)
        self.git_dir = self.repo_path / ".git"

    def _run_git(self, *args: str) -> Optional[str]:
        """Run a git command and return stdout."""
        try:
            result = subprocess.run(
                ["git", *args],
                cwd=str(self.repo_path),
                capture_output=True,
                text=True,
                timeout=60
            )
            if result.returncode != 0:
                error_text = (result.stderr or result.stdout or "Unknown git error").strip()
                logger.error("Git command failed (%s): %s", " ".join(args), error_text)
                return None
            # An empty stdout is still a successful command (notably git push).
            return result.stdout.strip()
        except Exception as e:
            logger.exception("Git command failed (%s): %s", " ".join(args), e)
            return None

    def get_status(self) -> Dict[str, Any]:
        """Get current git status."""
        stdout = self._run_git("status", "--short")
        return {
            "branch": self._run_git("branch", "--show-current") or "unknown",
            "status": stdout.split("\n") if stdout else [],
            "remote": self._run_git("remote", "-v") or "none"
        }

    def commit_and_push(self, message: str = None) -> bool:
        """Stage all changes, commit, and push to GitHub."""
        if not config.AUTO_COMMIT:
            logger.info("Auto-commit disabled in config.")
            return False

        # Check if there are changes
        status = self._run_git("status", "--porcelain")
        if not status:
            logger.info("No changes to commit.")
            return True

        # Check GitHub token
        if not config.GITHUB_TOKEN:
            logger.error("GITHUB_TOKEN not set. Cannot push to GitHub.")
            return False

        try:
            # Configure git identity if not set
            self._run_git("config", "user.name", "Auto-Update-Bot")
            self._run_git("config", "user.email", "bot@auto-update.example.com")

            # Stage all changes
            self._run_git("add", ".")

            # Commit
            commit_msg = message or f"Auto-update: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')}"
            commit_result = self._run_git("commit", "-m", commit_msg)
            if commit_result is None:
                # No changes committed (maybe already up to date)
                logger.info("Commit skipped - no new changes or already committed.")
                return True

            # Rebase the new local commit on top of the latest remote commit.
            # This must happen AFTER committing; otherwise Git refuses because
            # the working tree contains staged or unstaged changes.
            pull_result = self._run_git("pull", "--rebase", "origin", config.GIT_BRANCH)
            if pull_result is None:
                logger.error("Pull/rebase failed after local commit; not pushing.")
                return False

            # Push
            push_result = self._run_git("push", "origin", config.GIT_BRANCH)
            if push_result is not None:
                logger.info(f"Successfully pushed to GitHub: {commit_msg}")
                # Log the evolution
                self.db.log_evolution(
                    action="git_sync",
                    description=f"Pushed commit: {commit_msg}",
                    success=True,
                    metadata=f"branch={config.GIT_BRANCH}"
                )
                return True
            else:
                logger.warning("Push may have succeeded or had conflicts.")
                return False

        except Exception as e:
            logger.error(f"Git sync error: {e}")
            self.db.log_evolution(
                action="git_sync_error",
                description=str(e),
                success=False,
                metadata="git_sync module"
            )
            return False

    def check_and_sync(self) -> bool:
        """Full sync check - pull first, then commit/push if needed."""
        # Stage/commit local changes first, then rebase and push inside
        # commit_and_push. Pulling before committing causes Git's
        # "cannot pull with rebase: You have unstaged changes" error.
        return self.commit_and_push()
