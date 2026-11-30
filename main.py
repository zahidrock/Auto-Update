# Auto-Update Bot - Main Entry Point

import asyncio
import sys
import logging
import os
from pathlib import Path

# Ensure the log directory exists in a fresh GitHub Actions checkout.
Path("logs").mkdir(parents=True, exist_ok=True)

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
  --once    : Run one complete cycle (harvest + validate + evolve + sync)
  --harvest : Run harvest only (scan for new scripts/sources)
  --validate: Run validation only (check stream quality)
  --evolve  : Run evolution only (AI code generation)
  --update  : Run auto-GitHub sync only
  --full    : Run full cycle with all modes
""")
print("=" * 60)

# Import bot modules
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from core import (
    config,
    database,
    harvester,
    evolver,
    validator,
    guard,
    stealth,
    git_sync,
    memory as memory_module,
    security as security_module,
)
from core.database import Database
from core.git_sync import GitSync
from core.evolver import CodeEvolver
from core.harvester import Harvester
from core.validator import StreamValidator
from core.guard import circuit_breaker, resource_guard
from core.stealth import StealthSession
from core.security import security_sanitizer

# Global bot instance
bot = None


def initialize_bot():
    """Initialize the bot and all modules."""
    global bot
    try:
        if len(sys.argv) > 1 and sys.argv[1].lower() == "--update":
            db = Database()
            bot = GitSync(db)
            logger.info("Git sync initialized successfully.")
            return True

        bot = AutoUpdateBot()
        asyncio.run(bot.initialize())
        logger.info("Bot initialized successfully.")
        return True
    except Exception as e:
        logger.error(f"Failed to initialize bot: {e}")
        print(f"\n[!] Error initializing bot: {e}")
        return False


async def run_harvest_cycle():
    """Run harvest cycle."""
    if not bot:
        return
    print("\n[Harvest] Starting harvest cycle...")
    await bot.run_harvest_cycle()
    print("[Harvest] Harvest cycle completed.")


async def run_validation_cycle():
    """Run validation cycle."""
    if not bot:
        return
    print("\n[Validation] Starting validation cycle...")
    await bot.run_validation_cycle()
    print("[Validation] Validation cycle completed.")


async def run_evolution_cycle():
    """Run evolution cycle."""
    if not bot:
        return
    print("\n[Evolution] Starting evolution cycle...")
    await bot.run_evolution_cycle()
    print("[Evolution] Evolution cycle completed.")


async def run_auto_update():
    """Run auto-update synchronization."""
    if not bot:
        return
    print("\n[GitSync] Running auto-update synchronization...")
    if isinstance(bot, GitSync):
        success = bot.check_and_sync()
        if not success:
            raise RuntimeError("GitHub synchronization failed. Check GitHub token and git logs.")
    else:
        await bot.run_auto_update()
    print("[GitSync] Auto-update synchronization completed.")


async def run_full_cycle():
    """Run one complete autonomous cycle of all operations."""
    if not bot:
        return
    print("\n" + "=" * 60)
    print("STARTING FULL AUTONOMOUS CYCLE")
    print("=" * 60)
    try:
        await bot.run_full_cycle()
        print("FULL CYCLE COMPLETED")
    except Exception as e:
        logger.error(f"Full cycle error: {e}")
        print(f"\n[!] Full cycle error: {e}")
    print("=" * 60 + "\n")


def main():
    """Main entry point."""
    global bot

    # Parse mode argument
    if len(sys.argv) > 1:
        mode = sys.argv[1].lower()
    else:
        mode = ""

    # Initialize bot if needed
    if mode in ["--once", "--harvest", "--validate", "--evolve", "--update", "--full"]:
        if not initialize_bot():
            return

    # Execute the selected mode
    if mode == "--once":
        asyncio.run(run_full_cycle())
    elif mode == "--harvest":
        asyncio.run(run_harvest_cycle())
    elif mode == "--validate":
        asyncio.run(run_validation_cycle())
    elif mode == "--evolve":
        asyncio.run(run_evolution_cycle())
    elif mode == "--update":
        asyncio.run(run_auto_update())
    elif mode == "--full":
        asyncio.run(run_full_cycle())
    else:
        # Start autonomous loop
        print("\n[Mode] Starting autonomous loop (press Ctrl+C to stop)...")
        print("       Use --once for single run, or run without args for continuous mode.")
        try:
            if not initialize_bot():
                return
            asyncio.run(bot.start_autonomous_loop())
        except KeyboardInterrupt:
            print("\n[!] Stop signal received. Shutting down...")
            if bot:
                bot.stop()
            logging.shutdown()
            sys.exit(0)


if __name__ == "__main__":
    main()
