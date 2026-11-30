# Auto-Update Bot - Main Entry Point

import asyncio
import sys
import logging
from pathlib import Path

# Setup basic logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(filename="logs/bot.log", encoding="utf-8", mode="a")
    ]
)

logger = logging.getLogger("AutoUpdateBot")

print("=" * 60)
print("🤖 Auto-Update Bot Starting...")
print("=" * 60)
print("""
This is the autonomous IPTV harvester and self-evolving bot.
Run with: python main.py

Available modes:
  --once    : Run one complete cycle
  --harvest : Run harvest only
  --validate: Run validation only
  --evolve  : Run evolution only
  --update  : Run auto-GitHub sync only
""")
print("=" * 60)

# Simple one-shot mode for now
if len(sys.argv) > 1:
    mode = sys.argv[1].lower()
    if mode == "--once":
        print("\n[Mode] Running one complete cycle...")
    elif mode == "--harvest":
        print("\n[Mode] Running harvest cycle only...")
    elif mode == "--validate":
        print("\n[Mode] Running validation cycle only...")
    elif mode == "--evolve":
        print("\n[Mode] Running evolution cycle only...")
    elif mode == "--update":
        print("\n[Mode] Running auto-update sync only...")
    else:
        print(f"\n[!] Unknown mode: {mode}")
        print("Available: --once, --harvest, --validate, --evolve, --update")
else:
    print("\n[Mode] Starting autonomous loop (press Ctrl+C to stop)...")
    print("       Use --once for single run, or run without args for continuous mode.")

print("=" * 60 + "\n")

# Just log and exit for now - full orchestrator can be enabled later
logging.getLogger("AutoUpdateBot").info("Bot initialized - use --once mode for single cycle")
