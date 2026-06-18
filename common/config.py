import os


def getenv(name: str, default: str) -> str:
    return os.getenv(name, default)


def getenv_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def getenv_float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def getenv_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


def redis_url() -> str:
    host = getenv("REDIS_HOST", "localhost")
    port = getenv_int("REDIS_PORT", 6379)
    db = getenv_int("REDIS_DB", 0)
    return f"redis://{host}:{port}/{db}"
