import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


def integers(name: str) -> frozenset[int]:
    return frozenset(int(value) for value in os.getenv(name, "").split(",") if value.strip())


def bounded(name: str, default: int, low: int, high: int) -> int:
    value = int(os.getenv(name, str(default)))
    if not low <= value <= high:
        raise ValueError(f"{name}: expected {low}–{high}")
    return value


def internal_url(name: str) -> str:
    raw = os.getenv(name, "").strip().rstrip("/")
    if raw:
        url = urlsplit(raw)
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or any((url.username, url.password, url.query, url.fragment, url.path))
        ):
            raise ValueError(f"{name}: expected HTTP(S) origin")
    return raw


@dataclass(frozen=True, slots=True)
class Config:
    token: str
    users: frozenset[int]
    admins: frozenset[int]
    groups: frozenset[int]
    data: Path
    platforms: frozenset[str]
    local_api: str = ""
    cobalt: str = ""
    cobalt_key: str = ""
    workers: int = 2
    max_mib: int = 128
    timeout: int = 240
    batch: int = 20
    verified_routes: frozenset[str] = frozenset()
    threads_token: str = ""
    jamendo_client: str = ""

    def verified(self, platform: str, provider: str, action: str) -> bool:
        base = f"{platform}:{provider.lower()}"
        return f"{base}:{action}" in self.verified_routes

    instagram_token: str = ""
    instagram_graph_version: str = ""
    instagram_owner: str = ""

    @property
    def max_upload(self) -> int:
        return min(self.max_mib, 1900 if self.local_api else 47) * 1024**2

    @property
    def max_input(self) -> int:
        return min(self.max_mib, 1900 if self.local_api else 19) * 1024**2

    @classmethod
    def from_env(cls) -> "Config":
        admins = integers("ADMIN_IDS")
        users = integers("ALLOWED_USER_IDS") | admins
        token = os.getenv("BOT_TOKEN", "").strip()
        if not token or not users or not admins:
            raise ValueError("Set BOT_TOKEN, ADMIN_IDS and optionally ALLOWED_USER_IDS")
        return cls(
            token,
            users,
            admins,
            integers("ALLOWED_GROUP_IDS"),
            Path(os.getenv("MYSAVER_DATA", "data")).resolve(),
            frozenset(os.getenv("VERIFIED_PLATFORMS", "").lower().replace(",", " ").split()),
            internal_url("LOCAL_BOT_API"),
            internal_url("COBALT_URL"),
            os.getenv("COBALT_API_KEY", ""),
            bounded("MYSAVER_WORKERS", 2, 1, 8),
            bounded("MYSAVER_MAX_MIB", 128, 1, 1900),
            bounded("MYSAVER_TIMEOUT", 240, 30, 1800),
            bounded("MYSAVER_BATCH", 20, 2, 100),
            frozenset(os.getenv("VERIFIED_ROUTES", "").lower().replace(",", " ").split()),
            os.getenv("THREADS_ACCESS_TOKEN", "").strip(),
            os.getenv("JAMENDO_CLIENT_ID", "").strip(),
            os.getenv("INSTAGRAM_ACCESS_TOKEN", "").strip(),
            os.getenv("INSTAGRAM_GRAPH_VERSION", "").strip(),
            os.getenv("INSTAGRAM_OWNER_USERNAME", "").strip().lower(),
        )
