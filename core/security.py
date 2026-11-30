"""
Security Sanitizer - Malware & Zero-Day Vulnerability Guard
Scans collected code for malicious patterns before execution.
"""
import re
import ast
import logging
from typing import List, Tuple

logger = logging.getLogger(__name__)

# Dangerous patterns in code
DANGEROUS_PATTERNS = [
    (r"eval\s*\(", "eval() usage"),
    (r"exec\s*\(", "exec() usage"),
    (r"__import__\s*\(", "dynamic import"),
    (r"compile\s*\(\s*['\"]", "compile() with string"),
    (r"os\.system\s*\(", "os.system() usage"),
    (r"subprocess\.(call|run|Popen|check_output)\s*\(", "subprocess usage"),
    (r"shell\s*=\s*True", "shell=True"),
    (r"rm\s+-rf", "rm -rf command"),
    (r"del\s+/[sq]", "del command"),
    (r"format\s+[a-z]:", "format drive"),
    (r"curl\s+.*\|\s*(ba)?sh", "curl pipe to shell"),
    (r"wget\s+.*\|\s*(ba)?sh", "wget pipe to shell"),
    (r"base64\.b64decode\s*\(", "base64 decode (potential payload)"),
    (r"pickle\.loads?\s*\(", "pickle deserialization"),
    (r"marshal\.loads?\s*\(", "marshal deserialization"),
    (r"ctypes\.CDLL\s*\(", "ctypes library loading"),
    (r"getattr\s*\(\s*__builtins__", "builtins access"),
    (r"open\s*\(\s*['\"](/etc/|C:\\\\Windows)", "system file access"),
    (r"socket\.socket\s*\(", "raw socket usage"),
    (r"keylog", "keylogger reference"),
    (r"reverse\s*shell", "reverse shell reference"),
    (r"\.exe['\"]\s*\)", "executable reference"),
    (r"powershell\s+-enc", "powershell encoded command"),
    (r"Invoke-Expression", "PowerShell IEX"),
    (r"Start-Process", "PowerShell process start"),
]

# Safe imports whitelist
SAFE_IMPORTS = {
    "requests", "aiohttp", "httpx", "urllib", "json", "re", "os", "sys",
    "time", "datetime", "asyncio", "typing", "pathlib", "logging",
    "sqlite3", "hashlib", "base64", "random", "string", "collections",
    "itertools", "functools", "math", "statistics", "csv", "io",
    "xml.etree.ElementTree", "html", "textwrap", "unicodedata",
    "dataclasses", "enum", "abc", "contextlib", "copy", "glob", "shutil",
    "tempfile", "unittest", "pytest", "bs4", "lxml", "m3u8", "crypto",
}

# Required for basic script operations
RESTRICTED_MODULES = {"subprocess", "ctypes", "pickle", "marshal", "socket", "multiprocessing"}


class SecuritySanitizer:
    """Scans code for security threats before sandbox execution."""

    def scan_code(self, code: str) -> Tuple[bool, List[str]]:
        """Returns (is_safe, list_of_threats)."""
        threats = []

        # Pattern-based scan
        for pattern, description in DANGEROUS_PATTERNS:
            matches = re.findall(pattern, code, re.IGNORECASE)
            if matches:
                threats.append(f"{description} ({len(matches)} occurrences)")

        # AST-based analysis
        try:
            tree = ast.parse(code)
            for node in ast.walk(tree):
                # Check imports
                if isinstance(node, (ast.Import, ast.ImportFrom)):
                    module = self._get_module_name(node)
                    if module and module.split(".")[0] in RESTRICTED_MODULES:
                        threats.append(f"restricted import: {module}")
                # Check calls
                elif isinstance(node, ast.Call):
                    func_name = self._get_call_name(node)
                    if func_name in ("eval", "exec", "compile", "__import__"):
                        threats.append(f"dangerous call: {func_name}()")
                    if func_name == "open" and self._is_system_path(node):
                        threats.append("system file access via open()")
        except SyntaxError:
            threats.append("syntax error (cannot parse)")

        is_safe = len(threats) == 0
        if not is_safe:
            logger.warning(f"Security scan FAILED: {threats}")
        return is_safe, threats

    def _get_module_name(self, node) -> str:
        if isinstance(node, ast.Import):
            return node.names[0].name if node.names else ""
        elif isinstance(node, ast.ImportFrom):
            return node.module or ""
        return ""

    def _get_call_name(self, node) -> str:
        if isinstance(node.func, ast.Name):
            return node.func.id
        elif isinstance(node.func, ast.Attribute):
            return node.func.attr
        return ""

    def _is_system_path(self, node) -> bool:
        for arg in node.args:
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                path = arg.value.lower()
                if path.startswith("/etc/") or path.startswith("c:\\windows") or path.startswith("/root/"):
                    return True
        return False

    def sanitize(self, code: str) -> str:
        """Remove dangerous lines (use only with extreme caution)."""
        lines = code.split("\n")
        safe_lines = []
        for line in lines:
            is_dangerous = any(re.search(p, line, re.IGNORECASE) for p, _ in DANGEROUS_PATTERNS)
            if not is_dangerous:
                safe_lines.append(line)
        return "\n".join(safe_lines)


# Global instance
security_sanitizer = SecuritySanitizer()
