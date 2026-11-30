"""Config loading and shared helpers. All settings come from config.yaml."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent / "config.yaml"


def load_config(path: Path | str = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is not set (see .env.example)")
    return value


def get_salt(cfg: dict[str, Any]) -> str:
    return _require_env(cfg["privacy"]["salt_env"])


def get_user_agent(cfg: dict[str, Any]) -> str:
    ua = cfg["user_agent"]
    return ua["template"].format(contact=_require_env(ua["contact_env"]))
