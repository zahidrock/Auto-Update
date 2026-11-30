"""
Guard Module - Circuit Breaker & Resource Guard
Prevents crashes from resource exhaustion and failing dependencies.
"""
import time
import psutil
import threading
from typing import Optional, Callable, Any

from . import config


class CircuitBreaker:
    """Circuit breaker pattern for failing external sources."""

    def __init__(self, threshold: int = None, reset_seconds: int = None):
        self.threshold = threshold or config.CIRCUIT_BREAKER_THRESHOLD
        self.reset_seconds = reset_seconds or config.CIRCUIT_BREAKER_RESET_SECONDS
        self._failures: dict = {}
        self._last_failure: dict = {}
        self._lock = threading.Lock()

    def is_open(self, key: str) -> bool:
        """Check if circuit is open (source blocked)."""
        with self._lock:
            if key not in self._failures:
                return False
            if time.time() - self._last_failure.get(key, 0) > self.reset_seconds:
                # Reset circuit after cooldown
                self._failures[key] = 0
                return False
            return self._failures[key] >= self.threshold

    def record_failure(self, key: str):
        with self._lock:
            self._failures[key] = self._failures.get(key, 0) + 1
            self._last_failure[key] = time.time()

    def record_success(self, key: str):
        with self._lock:
            self._failures[key] = 0


class ResourceGuard:
    """Monitors memory and CPU to prevent system crashes."""

    def __init__(self, max_memory_percent: float = 85.0, max_cpu_percent: float = 90.0):
        self.max_memory_percent = max_memory_percent
        self.max_cpu_percent = max_cpu_percent

    def check_memory(self) -> bool:
        """Returns True if memory usage is safe."""
        return psutil.virtual_memory().percent < self.max_memory_percent

    def check_cpu(self) -> bool:
        """Returns True if CPU usage is safe."""
        return psutil.cpu_percent(interval=0.5) < self.max_cpu_percent

    def is_safe_to_continue(self) -> bool:
        """Check all resource limits."""
        return self.check_memory() and self.check_cpu()

    def wait_if_needed(self, timeout: float = 60):
        """Wait for resources to free up."""
        start = time.time()
        while not self.is_safe_to_continue():
            if time.time() - start > timeout:
                return False
            time.sleep(2)
        return True


# Global instances
circuit_breaker = CircuitBreaker()
resource_guard = ResourceGuard()
