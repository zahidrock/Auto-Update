"""
CI Guardrails for GitHub Actions IPTV Pipeline:
  - GitHub API Rate Limit monitoring (`core` & `search`)
  - Controlled retry with exponential backoff for transient command failures
  - Mandatory pre-replace backup & post-update integrity verification
  - Non-destructive commit that preserves historical data & snapshots
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import List


def log(msg: str) -> None:
    print(f"[CIGuard] {msg}", flush=True)


def _write_github_env_low_quota(
    low_quota: bool,
    core_rem: int | None = None,
    search_rem: int | None = None,
) -> None:
    flag_val = "1" if low_quota else "0"
    os.environ["GH_API_LOW_QUOTA"] = flag_val
    if core_rem is not None:
        os.environ["GH_CORE_REMAINING"] = str(core_rem)
    if search_rem is not None:
        os.environ["GH_SEARCH_REMAINING"] = str(search_rem)

    gh_env = (os.getenv("GITHUB_ENV") or "").strip()
    if not gh_env:
        return

    try:
        env_path = Path(gh_env)
        env_path.parent.mkdir(parents=True, exist_ok=True)
        lines = [f"GH_API_LOW_QUOTA={flag_val}"]
        if core_rem is not None:
            lines.append(f"GH_CORE_REMAINING={core_rem}")
        if search_rem is not None:
            lines.append(f"GH_SEARCH_REMAINING={search_rem}")
        with env_path.open("a", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
    except Exception as exc:
        log(f"WARNING: Could not write low-quota flag to GITHUB_ENV ({exc}).")


def check_rate_limit(min_core: int = 25, min_search: int = 5) -> int:
    token = (os.getenv("GITHUB_TOKEN") or os.getenv("GH_TOKEN") or "").strip()
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "TestBot-IPTV-CI-Guard",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"

    req = urllib.request.Request("https://api.github.com/rate_limit", headers=headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            payload = json.loads(resp.read().decode("utf-8", errors="ignore"))
    except urllib.error.HTTPError as exc:
        log(f"Rate limit check HTTP {exc.code}; enabling low-quota mode via GITHUB_ENV.")
        _write_github_env_low_quota(True)
        return 0
    except Exception as exc:
        log(f"Rate limit check network error ({exc}); enabling low-quota mode via GITHUB_ENV.")
        _write_github_env_low_quota(True)
        return 0

    resources = payload.get("resources") if isinstance(payload, dict) else {}
    core = (resources or {}).get("core") or {}
    search = (resources or {}).get("search") or {}

    core_rem = int(core.get("remaining", 999))
    core_lim = int(core.get("limit", 5000))
    core_reset = int(core.get("reset", 0))

    search_rem = int(search.get("remaining", 999))
    search_lim = int(search.get("limit", 30))
    search_reset = int(search.get("reset", 0))

    core_reset_str = datetime.datetime.fromtimestamp(core_reset, tz=datetime.timezone.utc).strftime("%H:%M:%S UTC") if core_reset else "unknown"
    search_reset_str = datetime.datetime.fromtimestamp(search_reset, tz=datetime.timezone.utc).strftime("%H:%M:%S UTC") if search_reset else "unknown"

    log(f"GitHub Core API: {core_rem}/{core_lim} remaining (reset {core_reset_str})")
    log(f"GitHub Search API: {search_rem}/{search_lim} remaining (reset {search_reset_str})")

    low_quota = False
    if core_rem < min_core:
        log(f"WARNING: Core API remaining ({core_rem}) < threshold ({min_core}). Marking low-quota mode.")
        low_quota = True
    if search_rem < min_search:
        log(f"WARNING: Search API remaining ({search_rem}) < threshold ({min_search}). Marking low-quota mode.")
        low_quota = True

    _write_github_env_low_quota(low_quota, core_rem=core_rem, search_rem=search_rem)
    return 0


def run_with_controlled_retry(cmd: List[str], attempts: int = 3, base_delay: float = 10.0) -> int:
    if not cmd:
        return 0
    if cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        return 0

    max_attempts = max(1, min(6, attempts))
    for attempt in range(1, max_attempts + 1):
        log(f"Executing (attempt {attempt}/{max_attempts}): {' '.join(cmd)}")
        proc = subprocess.run(cmd, check=False)
        if proc.returncode == 0:
            return 0
        if attempt < max_attempts:
            sleep_sec = min(120.0, base_delay * (2 ** (attempt - 1)))
            log(f"Command exited with {proc.returncode}. Controlled retry in {sleep_sec:.1f}s...")
            time.sleep(sleep_sec)
        else:
            log(f"Command failed after {max_attempts} attempts with exit code {proc.returncode}.")
            return proc.returncode
    return 1


def _count_extinf(path: Path) -> int:
    if not path.exists():
        return 0
    txt = path.read_text(encoding="utf-8", errors="ignore")
    return sum(1 for ln in txt.splitlines() if ln.strip().startswith("#EXTINF"))


def ensure_backup(playlist: Path, last_good: Path, snapshot_dir: Path) -> int:
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d_%H%M%S")

    if playlist.exists() and playlist.stat().st_size > 0:
        snap_file = snapshot_dir / f"{playlist.stem}_pre_{stamp}.m3u"
        shutil.copy2(playlist, snap_file)
        log(f"Created pre-update snapshot: {snap_file} ({_count_extinf(snap_file)} entries)")
        if not last_good.exists() or last_good.stat().st_size == 0:
            shutil.copy2(playlist, last_good)
            log(f"Initialized {last_good} from {playlist}")
    elif last_good.exists() and last_good.stat().st_size > 0:
        shutil.copy2(last_good, playlist)
        log(f"Restored {playlist} from {last_good} before update.")
    else:
        log("No existing playlist or last-good backup found yet; initial run will create baseline.")
    return 0


def verify_playlist_backup(playlist: Path, last_good: Path, snapshot_dir: Path) -> int:
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    cur_count = _count_extinf(playlist)
    good_count = _count_extinf(last_good)

    if cur_count == 0 and good_count > 0:
        log(f"ALERT: {playlist} has 0 entries while {last_good} has {good_count}. Rolling back!")
        shutil.copy2(last_good, playlist)
        return 0

    if cur_count > 0:
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d_%H%M%S")
        post_snap = snapshot_dir / f"{playlist.stem}_verified_{stamp}.m3u"
        shutil.copy2(playlist, post_snap)
        shutil.copy2(playlist, last_good)
        log(f"Verified {playlist} ({cur_count} entries), synced {last_good}, saved {post_snap.name}")
    return 0


def safe_git_commit(message: str) -> int:
    # Never delete files or run destructive git clean
    status_proc = subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True, check=False)
    if status_proc.returncode != 0:
        log("ERROR: git status failed.")
        return status_proc.returncode if status_proc.returncode != 0 else 1
    if not (status_proc.stdout or "").strip():
        log("No file changes detected; skipping commit.")
        return 0

    subprocess.run(["git", "config", "user.name", "github-actions[bot]"], check=False)
    subprocess.run(["git", "config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com"], check=False)

    # Stage only known non-destructive data/playlist/dashboard files
    candidates = [
        "playlist.m3u",
        "custom_playlist.m3u",
        "bd_all_ott_playlist.m3u",
        "custom_unmatched_suggestions.txt",
        "playlist.last_good.m3u",
        "discovered_imported.m3u",
        "discovered_sources.json",
        "mined_scraper_patterns.json",
        "synthesized_endpoints.json",
        "synthesized_ott_scraper.json",
        "synthesized_ott_scraper.m3u",
        "synthesized_ott_scraper.py",
        "source_health.json",
        "source_history.json",
        "source_intelligence.json",
        "source_failure_state.json",
        "channel_recovery_queue.json",
        "performance_history.json",
        "performance_dashboard.json",
        "dashboard.md",
        "README.md",
        ".pruner_snapshots",
    ]
    existing_paths = [p for p in candidates if Path(p).exists()]
    if not existing_paths:
        return 0

    subprocess.run(["git", "reset", "HEAD", "--quiet"], check=False)
    add_proc = subprocess.run(["git", "add", "--"] + existing_paths, check=False)
    if add_proc.returncode != 0:
        log(f"ERROR: git add failed with exit code {add_proc.returncode}.")
        return add_proc.returncode if add_proc.returncode != 0 else 1

    staged_diff = subprocess.run(["git", "diff", "--cached", "--quiet"], check=False)
    if staged_diff.returncode == 0:
        log("Nothing staged after allowlist filtering; skipping commit.")
        return 0

    commit_proc = subprocess.run(["git", "commit", "-m", message], check=False)
    if commit_proc.returncode != 0:
        log(f"ERROR: git commit failed with exit code {commit_proc.returncode}; skipping push.")
        return commit_proc.returncode if commit_proc.returncode != 0 else 1

    push_proc = subprocess.run(["git", "push"], check=False)
    if push_proc.returncode == 0:
        return 0

    log("git push failed (possibly concurrent push); pulling --rebase and retrying...")
    for attempt in range(1, 4):
        pull_proc = subprocess.run(["git", "pull", "--rebase", "--autostash"], check=False)
        if pull_proc.returncode != 0:
            log(f"git pull --rebase attempt {attempt}/3 exited with {pull_proc.returncode}.")
        retry_push = subprocess.run(["git", "push"], check=False)
        if retry_push.returncode == 0:
            log(f"git push succeeded on retry attempt {attempt}/3.")
            return 0
        if attempt < 3:
            sleep_sec = 5.0 * attempt
            log(f"git push attempt {attempt}/3 failed (exit {retry_push.returncode}); retrying in {sleep_sec:.1f}s...")
            time.sleep(sleep_sec)
        else:
            log(f"ERROR: git push failed after retries (exit {retry_push.returncode}).")
            return retry_push.returncode if retry_push.returncode != 0 else 1

    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="GitHub Actions Guardrails")
    sub = parser.add_subparsers(dest="command", required=True)

    p_rl = sub.add_parser("check-rate-limit")
    p_rl.add_argument("--min-core", type=int, default=25)
    p_rl.add_argument("--min-search", type=int, default=5)

    p_rt = sub.add_parser("retry")
    p_rt.add_argument("--attempts", type=int, default=3)
    p_rt.add_argument("--base-delay", type=float, default=10.0)
    p_rt.add_argument("cmd", nargs=argparse.REMAINDER)

    p_eb = sub.add_parser("ensure-backup")
    p_eb.add_argument("--playlist", type=Path, default=Path("playlist.m3u"))
    p_eb.add_argument("--last-good", type=Path, default=Path("playlist.last_good.m3u"))
    p_eb.add_argument("--snapshot-dir", type=Path, default=Path(".pruner_snapshots"))

    p_vb = sub.add_parser("verify-playlist-backup")
    p_vb.add_argument("--playlist", type=Path, default=Path("playlist.m3u"))
    p_vb.add_argument("--last-good", type=Path, default=Path("playlist.last_good.m3u"))
    p_vb.add_argument("--snapshot-dir", type=Path, default=Path(".pruner_snapshots"))

    p_gc = sub.add_parser("safe-git-commit")
    p_gc.add_argument("--message", type=str, default="chore(iptv): automated update")

    args = parser.parse_args()
    if args.command == "check-rate-limit":
        return check_rate_limit(min_core=args.min_core, min_search=args.min_search)
    if args.command == "retry":
        return run_with_controlled_retry(args.cmd, attempts=args.attempts, base_delay=args.base_delay)
    if args.command == "ensure-backup":
        return ensure_backup(args.playlist, args.last_good, args.snapshot_dir)
    if args.command == "verify-playlist-backup":
        return verify_playlist_backup(args.playlist, args.last_good, args.snapshot_dir)
    if args.command == "safe-git-commit":
        return safe_git_commit(args.message)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```[cite: 6, 8, 9]
