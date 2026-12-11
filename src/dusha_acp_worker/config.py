from __future__ import annotations

import ipaddress
import json
import os
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any

LOOPBACK = {"127.0.0.1", "::1", "localhost"}


@dataclass
class DiscordConfig:
    token: str = ""
    token_env: str = "DISCORD_TOKEN"
    allowed_user_ids: list[int] = field(default_factory=list)
    sync_commands: bool = True

    def resolved_token(self) -> str:
        return self.token or os.environ.get(self.token_env, "")


@dataclass
class DushaConfig:
    url: str = ""
    token: str = ""
    token_env: str = "DUSHA_TOKEN"
    harness: str = "discord"
    consumer: str = "dusha-acp-worker"
    poll_interval_seconds: float = 30

    def resolved_token(self) -> str:
        return self.token or os.environ.get(self.token_env, "")


def is_loopback(host: str) -> bool:
    if host in LOOPBACK:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


@dataclass
class ServerConfig:
    enabled: bool = True
    hosts: list[str] = field(default_factory=lambda: ["127.0.0.1", "tailscale"])
    port: int = 8768
    history_limit: int = 200


@dataclass
class Config:
    discord: DiscordConfig = field(default_factory=DiscordConfig)
    dusha: DushaConfig = field(default_factory=DushaConfig)
    server: ServerConfig = field(default_factory=ServerConfig)
    debounce_seconds: float = 2.0
    state_file: str = "state.json"
    base_dir: Path = field(default_factory=Path.cwd)

    @property
    def state_path(self) -> Path:
        return self.base_dir / Path(self.state_file).expanduser()


def _section(kind: type, raw: Any, name: str) -> Any:
    if not isinstance(raw, dict):
        raise ValueError(f"'{name}' must be an object")
    known = {item.name for item in fields(kind)}
    unknown = sorted(set(raw) - known)
    if unknown:
        raise ValueError(f"unknown '{name}' field(s): {unknown}")
    return kind(**raw)


def parse(raw: dict[str, Any], base_dir: Path) -> Config:
    raw = dict(raw)
    if "agent" in raw:
        raise ValueError("'agent' moved to the acp plugin of dusha-plugin-collections, see the README")
    raw_server = raw.get("server")
    explicit_hosts = isinstance(raw_server, dict) and "hosts" in raw_server
    sections = {"discord": DiscordConfig, "dusha": DushaConfig, "server": ServerConfig}
    parts = {name: _section(kind, raw.pop(name, {}), name) for name, kind in sections.items()}
    config = _section(Config, raw, "config")
    for name, value in parts.items():
        setattr(config, name, value)
    config.base_dir = base_dir
    if not config.dusha.url:
        raise ValueError("'dusha.url' is required, it runs the agent")
    if not isinstance(config.server.hosts, list) or not all(
        isinstance(item, str) and item.strip() for item in config.server.hosts
    ):
        raise ValueError("'server.hosts' must be a list of non-empty host strings")
    if not 0 <= config.server.port <= 65535:
        raise ValueError("'server.port' must be between 0 and 65535")
    if config.server.history_limit < 0:
        raise ValueError("'server.history_limit' must be >= 0")
    if config.server.enabled and not config.dusha.resolved_token():
        if explicit_hosts and any(not is_loopback(item) for item in config.server.hosts):
            raise ValueError("'server.hosts' requires a dusha token for non-loopback addresses")
        config.server.hosts = ["127.0.0.1"]
    return config


def load(path: Path) -> Config:
    return parse(json.loads(path.read_text(encoding="utf-8")), path.resolve().parent)
