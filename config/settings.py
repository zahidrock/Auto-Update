import os
from pathlib import Path

# Base project configuration
BASE_DIR = Path(__file__).resolve().parent.parent

# Database configuration
DATABASE_PATH = BASE_DIR / "storage" / "system.db"

# Security configurations
PRIVATE_IP_BLOCKING = True
UNSAFE_REDIRECT_PROTECTION = True
DNS_REBINDING_PROTECTION = True

# Network settings
REQUEST_TIMEOUT = 10
RATE_LIMIT_DELAY = 1.0 # seconds
MAX_RETRIES = 3

# Logging
LOG_DIR = BASE_DIR / "logs"
LOG_LEVEL = "INFO"
