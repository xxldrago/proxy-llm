#!/usr/bin/env python3
"""Local helper for the proxy-llm WebUI.

The WebUI runs on the VPS and is opened through the SSH tunnel on
http://127.0.0.1:8081. Its "Models & Agents" page calls this helper on
http://127.0.0.1:8082 to write gateway settings into the AI agents that live on
this computer. Only browser requests from the tunnelled WebUI origin are
accepted.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import stat
import sys
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

try:
    import yaml
except Exception:  # pragma: no cover - optional dependency
    yaml = None

HOST = os.environ.get("PROXY_LLM_BRIDGE_HOST", "127.0.0.1")
PORT = int(os.environ.get("PROXY_LLM_BRIDGE_PORT") or os.environ.get("BRIDGE_PORT") or "8082")
ALLOWED_ORIGINS = {"http://127.0.0.1:8081", "http://localhost:8081"}
PROVIDER_ID = "ofu-vps"
PROVIDER_NAME = "OFU VPS (Free Models)"
WRITE_LOCK = threading.Lock()

AGENTS = [
    {
        "id": "opencode",
        "name": "OpenCode (Desktop / CLI)",
        "hint": "~/.config/opencode/opencode.json + opencode.jsonc — all models",
    },
    {
        "id": "hermes",
        "name": "Hermes Agent",
        "hint": "~/.hermes/config.yaml — provider ofu-vps + all models",
    },
    {
        "id": "claude-code",
        "name": "Claude Code",
        "hint": "~/.claude/settings.json — Anthropic Messages endpoint",
    },
    {
        "id": "codex",
        "name": "Codex CLI",
        "hint": "~/.codex/config.toml — Responses API",
    },
    {
        "id": "cline",
        "name": "Cline",
        "hint": "~/.cline/data/settings/providers.json",
    },
    {
        "id": "continue",
        "name": "Continue",
        "hint": "~/.continue/config.yaml — all models",
    },
    {
        "id": "aider",
        "name": "Aider",
        "hint": "~/.aider.conf.yml",
    },
    {
        "id": "openclaw",
        "name": "OpenClaw",
        "hint": "~/.openclaw/config.json",
    },
    {
        "id": "generic",
        "name": "Any other agent",
        "hint": "Copy the base URL, API key and model",
    },
]
AGENT_BY_ID = {agent["id"]: agent for agent in AGENTS}

CLAUDE_ENV_KEYS = (
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_DEFAULT_HAIKU_MODEL",
    "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_DEFAULT_OPUS_MODEL",
)


def tilde(path: Path | str) -> str:
    text = str(path)
    home = str(Path.home())
    return "~" + text[len(home):] if text.startswith(home) else text


def mask(value: str) -> str:
    if len(value) <= 12:
        return "***"
    return value[:4] + "…" + value[-4:]


def client_config_path() -> Path:
    return Path.home() / ".config" / "proxy-llm" / "client.json"


def load_client() -> dict:
    path = client_config_path()
    if not path.exists():
        raise RuntimeError("missing ~/.config/proxy-llm/client.json; run scripts/tunnel.sh install")
    data = json.loads(path.read_text(encoding="utf-8"))
    base = str(data.get("base_url") or "").rstrip("/")
    key = str(data.get("api_key") or "")
    if not base or not key:
        raise RuntimeError("client.json needs base_url and api_key")
    anthropic = str(data.get("anthropic_base_url") or re.sub(r"/v1$", "", base)).rstrip("/")
    return {"base_url": base, "api_key": key, "anthropic_base_url": anthropic}


def strip_jsonc(text: str) -> str:
    out: list[str] = []
    i = 0
    length = len(text)
    in_string = False
    while i < length:
        char = text[i]
        if in_string:
            out.append(char)
            if char == "\\" and i + 1 < length:
                out.append(text[i + 1])
                i += 2
                continue
            if char == '"':
                in_string = False
            i += 1
            continue
        if char == '"':
            in_string = True
            out.append(char)
            i += 1
            continue
        if char == "/" and i + 1 < length and text[i + 1] == "/":
            while i < length and text[i] != "\n":
                i += 1
            continue
        if char == "/" and i + 1 < length and text[i + 1] == "*":
            i += 2
            while i + 1 < length and not (text[i] == "*" and text[i + 1] == "/"):
                i += 1
            i += 2
            continue
        out.append(char)
        i += 1
    return re.sub(r",(\s*[}\]])", r"\1", "".join(out))


def read_json_file(path: Path) -> dict | None:
    if not path.exists():
        return None
    raw = path.read_text(encoding="utf-8")
    if not raw.strip():
        return {}
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        value = json.loads(strip_jsonc(raw))
    if not isinstance(value, dict):
        raise RuntimeError(f"{tilde(path)} is not a JSON object")
    return value


def dump_json(data: dict) -> str:
    return json.dumps(data, indent=2, ensure_ascii=False) + "\n"


def require_yaml() -> None:
    if yaml is None:
        raise RuntimeError("PyYAML is required to edit YAML configs")


def yaml_load(path: Path) -> dict:
    require_yaml()
    if not path.exists():
        return {}
    text = path.read_text(encoding="utf-8")
    if not text.strip():
        return {}
    data = yaml.safe_load(text)
    if not isinstance(data, dict):
        raise RuntimeError(f"{tilde(path)} is not a YAML mapping")
    return data


def yaml_dump(data: dict) -> str:
    require_yaml()
    return yaml.safe_dump(data, sort_keys=False, allow_unicode=True)


def write_text(path: Path, text: str) -> Path | None:
    path.parent.mkdir(parents=True, exist_ok=True)
    backup = path.with_name(path.name + ".bak-proxy-llm")
    if path.exists():
        shutil.copy2(path, backup)
        mode = stat.S_IMODE(path.stat().st_mode)
    else:
        backup = None
        mode = 0o600
    tmp = path.with_name(path.name + ".tmp-proxy-llm")
    tmp.write_text(text, encoding="utf-8")
    os.chmod(tmp, mode)
    os.replace(tmp, path)
    return backup


def commit(plan: list[dict]) -> list[dict]:
    files: list[dict] = []
    for item in plan:
        path: Path = item["path"]
        content: str = item["content"]
        if path.exists() and path.read_text(encoding="utf-8") == content:
            files.append({"path": tilde(path), "action": "unchanged"})
            continue
        action = "updated" if path.exists() else "created"
        backup = write_text(path, content)
        entry = {"path": tilde(path), "action": action}
        if backup:
            entry["backup"] = tilde(backup)
        files.append(entry)
    return files


def pretty_name(model_id: str) -> str:
    if model_id == "auto":
        return "Auto — failover chain"
    if model_id == "strong":
        return "Strong — failover chain"
    tail = model_id.split("/")[-1]
    return tail.replace(":free", " (free)")


def normalize_model(item: dict) -> dict:
    meta = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
    context = (
        item.get("context_window")
        or item.get("context_length")
        or meta.get("context_window")
        or meta.get("context_length")
        or 0
    )
    output = (
        item.get("max_tokens")
        or item.get("max_output")
        or meta.get("max_output")
        or meta.get("max_tokens")
        or 0
    )
    reasoning = bool(item["reasoning"] if "reasoning" in item else meta.get("reasoning"))
    modalities = meta.get("input_modalities") or item.get("input_modalities") or []
    vision = bool(item.get("vision")) or "image" in modalities
    tools_value = item.get("tools") if "tools" in item else (item.get("tool_call") if "tool_call" in item else meta.get("tool_call", True))
    return {
        "id": str(item.get("id")),
        "context": int(context or 0),
        "output": int(output or 0),
        "reasoning": reasoning,
        "vision": vision,
        "tools": bool(tools_value),
    }


def fallback_models(model_ids: list, model: str) -> dict:
    result: dict[str, dict] = {}
    for model_id in list(model_ids or []) + ([model] if model else []):
        if isinstance(model_id, str) and model_id and model_id not in result:
            result[model_id] = {
                "id": model_id,
                "context": 0,
                "output": 0,
                "reasoning": False,
                "vision": False,
                "tools": True,
            }
    return result


def fetch_models(cfg: dict, model_ids: list, model: str) -> dict:
    result: dict[str, dict] = {}
    try:
        request = urllib.request.Request(
            cfg["base_url"] + "/models",
            headers={"Authorization": "Bearer " + cfg["api_key"], "Accept": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=20) as response:
            payload = json.load(response)
        for item in payload.get("data", []) or []:
            if isinstance(item, dict) and item.get("id"):
                info = normalize_model(item)
                result[info["id"]] = info
    except Exception:
        result = {}
    if not result:
        result = fallback_models(model_ids, model)
    if not result:
        raise RuntimeError("could not load the model list from " + cfg["base_url"] + "/models")
    if model and model not in result:
        result.update(fallback_models([], model))
    return result


# --- OpenCode -------------------------------------------------------------


def opencode_entries(models: dict, existing: dict, new_schema: bool) -> dict:
    entries: dict[str, dict] = {}
    for model_id, info in models.items():
        old = existing.get(model_id) if isinstance(existing.get(model_id), dict) else {}
        name = old.get("name") or pretty_name(model_id)
        entry: dict = {"modelID": model_id, "name": name} if new_schema else {"name": name}
        old_limit = old.get("limit") if isinstance(old.get("limit"), dict) else {}
        context = info["context"] or int(old_limit.get("context") or 0)
        output = info["output"] or int(old_limit.get("output") or 0)
        if context or output:
            entry["limit"] = {"context": context or 128000, "output": output or 16384}
        if info["reasoning"] or old.get("reasoning"):
            entry["reasoning"] = True
        entries[model_id] = entry
    return entries


def opencode_plan(cfg: dict, models: dict, model: str, undo: bool = False) -> list[dict]:
    base_dir = Path.home() / ".config" / "opencode"
    paths = [base_dir / "opencode.json", base_dir / "opencode.jsonc"]
    chosen = [path for path in paths if path.exists()]
    if not chosen and not undo:
        chosen = [base_dir / "opencode.json"]
    if not chosen:
        raise RuntimeError("no OpenCode config found")
    plan: list[dict] = []
    for path in chosen:
        data = read_json_file(path)
        if data is None:
            data = {}
        new_schema = "providers" in data and "provider" not in data
        root_key = "providers" if new_schema else "provider"
        providers = data.get(root_key) if isinstance(data.get(root_key), dict) else {}
        if undo:
            if PROVIDER_ID in providers:
                providers.pop(PROVIDER_ID, None)
                data[root_key] = providers
                plan.append({"path": path, "content": dump_json(data)})
            continue
        existing_provider = providers.get(PROVIDER_ID) if isinstance(providers.get(PROVIDER_ID), dict) else {}
        existing_models = existing_provider.get("models") if isinstance(existing_provider.get("models"), dict) else {}
        entries = opencode_entries(models, existing_models, new_schema)
        if new_schema:
            providers[PROVIDER_ID] = {
                "name": PROVIDER_NAME,
                "package": "@opencode/ai/providers/openai-compatible",
                "settings": {"baseURL": cfg["base_url"], "apiKey": cfg["api_key"]},
                "models": entries,
            }
        else:
            providers[PROVIDER_ID] = {
                "npm": "@ai-sdk/openai-compatible",
                "name": PROVIDER_NAME,
                "options": {"baseURL": cfg["base_url"], "apiKey": cfg["api_key"]},
                "models": entries,
            }
        data[root_key] = providers
        plan.append({"path": path, "content": dump_json(data)})
    if not plan:
        raise RuntimeError("OpenCode is not configured with ofu-vps")
    return plan


# --- Hermes Agent ---------------------------------------------------------


def hermes_provider(cfg: dict, models: dict) -> dict:
    return {
        "name": "OFU VPS",
        "api": cfg["base_url"],
        "api_key": cfg["api_key"],
        "transport": "chat_completions",
        "discover_models": False,
        "models": list(models.keys()),
    }


def hermes_plan(cfg: dict, models: dict, model: str, undo: bool = False) -> list[dict]:
    path = Path.home() / ".hermes" / "config.yaml"
    data = yaml_load(path)
    providers = data.get("providers") if isinstance(data.get("providers"), dict) else {}
    model_cfg = data.get("model") if isinstance(data.get("model"), dict) else {}
    if undo:
        if PROVIDER_ID not in providers:
            raise RuntimeError("Hermes is not configured with ofu-vps")
        providers.pop(PROVIDER_ID, None)
        if providers:
            data["providers"] = providers
        else:
            data.pop("providers", None)
        if model_cfg.get("provider") == "custom:" + PROVIDER_ID:
            model_cfg.pop("provider", None)
            model_cfg.pop("default", None)
            if model_cfg:
                data["model"] = model_cfg
            else:
                data.pop("model", None)
    else:
        providers[PROVIDER_ID] = hermes_provider(cfg, models)
        data["providers"] = providers
        model_cfg["provider"] = "custom:" + PROVIDER_ID
        model_cfg["default"] = model
        data["model"] = model_cfg
    return [{"path": path, "content": yaml_dump(data)}]


# --- Claude Code ----------------------------------------------------------


def claude_plan(cfg: dict, models: dict, model: str, undo: bool = False) -> list[dict]:
    path = Path.home() / ".claude" / "settings.json"
    data = read_json_file(path)
    if data is None:
        data = {}
    env = data.get("env") if isinstance(data.get("env"), dict) else {}
    if undo:
        if env.get("ANTHROPIC_BASE_URL") != cfg["anthropic_base_url"]:
            raise RuntimeError("Claude Code is not configured with this gateway")
        for key in CLAUDE_ENV_KEYS:
            env.pop(key, None)
    else:
        env.update(
            {
                "ANTHROPIC_BASE_URL": cfg["anthropic_base_url"],
                "ANTHROPIC_AUTH_TOKEN": cfg["api_key"],
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": model,
                "ANTHROPIC_DEFAULT_SONNET_MODEL": model,
                "ANTHROPIC_DEFAULT_OPUS_MODEL": model,
            }
        )
    data["env"] = env
    return [{"path": path, "content": dump_json(data)}]


# --- Codex CLI ------------------------------------------------------------


CODEX_ROOT_START = "# proxy-llm:start"
CODEX_ROOT_END = "# proxy-llm:end"
CODEX_PROVIDER_START = "# proxy-llm:provider:start"
CODEX_PROVIDER_END = "# proxy-llm:end-provider"


def strip_marked_block(text: str, start: str, end: str) -> str:
    lines = text.splitlines(keepends=True)
    kept: list[str] = []
    skipping = False
    for line in lines:
        marker = line.strip()
        if marker.startswith(start):
            skipping = True
            continue
        if skipping:
            if marker.startswith(end):
                skipping = False
            continue
        kept.append(line)
    return "".join(kept)


def codex_root_block(model: str) -> str:
    return (
        f"{CODEX_ROOT_START}\n"
        f"model = {json.dumps(model)}\n"
        'model_provider = "ofu-vps"\n'
        f"{CODEX_ROOT_END}\n"
    )


def codex_provider_block(cfg: dict) -> str:
    return (
        f"{CODEX_PROVIDER_START}\n"
        "[model_providers.ofu-vps]\n"
        'name = "OFU VPS (Free Models)"\n'
        f"base_url = {json.dumps(cfg['base_url'])}\n"
        'wire_api = "responses"\n'
        f"experimental_bearer_token = {json.dumps(cfg['api_key'])}\n"
        f"{CODEX_PROVIDER_END}\n"
    )


def codex_plan(cfg: dict, models: dict, model: str, undo: bool = False) -> list[dict]:
    path = Path.home() / ".codex" / "config.toml"
    text = path.read_text(encoding="utf-8") if path.exists() else ""
    had_markers = CODEX_ROOT_START in text or CODEX_PROVIDER_START in text
    if undo and not had_markers:
        raise RuntimeError("Codex is not configured with ofu-vps")
    cleaned = strip_marked_block(text, CODEX_ROOT_START, CODEX_ROOT_END)
    cleaned = strip_marked_block(cleaned, CODEX_PROVIDER_START, CODEX_PROVIDER_END)
    if undo:
        return [{"path": path, "content": cleaned.strip() + ("\n" if cleaned.strip() else "")}]
    lines = cleaned.splitlines()
    kept: list[str] = []
    in_table = False
    for line in lines:
        stripped = line.lstrip()
        if stripped.startswith("["):
            in_table = True
        if not in_table and re.match(r"^\s*(model|model_provider)\s*=", line):
            continue
        kept.append(line)
    rest = "\n".join(kept).strip()
    body = codex_root_block(model)
    if rest:
        body += "\n" + rest + "\n\n"
    else:
        body += "\n"
    body += codex_provider_block(cfg)
    return [{"path": path, "content": body}]


# --- Cline ----------------------------------------------------------------


def cline_plan(cfg: dict, models: dict, model: str, undo: bool = False) -> list[dict]:
    path = Path.home() / ".cline" / "data" / "settings" / "providers.json"
    data = read_json_file(path)
    if data is None:
        data = {}
    providers = data.get("providers") if isinstance(data.get("providers"), dict) else {}
    if undo:
        current = providers.get("openai-compatible")
        if not isinstance(current, dict) or current.get("baseUrl") != cfg["base_url"]:
            raise RuntimeError("Cline is not configured with this gateway")
        providers.pop("openai-compatible", None)
        if data.get("lastUsedProvider") == "openai-compatible":
            data.pop("lastUsedProvider", None)
    else:
        current = providers.get("openai-compatible") if isinstance(providers.get("openai-compatible"), dict) else {}
        current.update(
            {
                "provider": "openai-compatible",
                "apiKey": cfg["api_key"],
                "model": model,
                "baseUrl": cfg["base_url"],
            }
        )
        providers["openai-compatible"] = current
        data.setdefault("version", 1)
        data["lastUsedProvider"] = "openai-compatible"
    data["providers"] = providers
    return [{"path": path, "content": dump_json(data)}]


# --- Continue -------------------------------------------------------------


def continue_entries(cfg: dict, models: dict) -> list[dict]:
    entries: list[dict] = []
    for model_id, info in models.items():
        entry = {
            "name": f"OFU VPS · {model_id}",
            "provider": "openai",
            "model": model_id,
            "apiBase": cfg["base_url"],
            "apiKey": cfg["api_key"],
            "roles": ["chat", "edit", "apply"],
        }
        if info["context"]:
            entry["contextLength"] = info["context"]
        entries.append(entry)
    return entries


def continue_plan(cfg: dict, models: dict, model: str, undo: bool = False) -> list[dict]:
    path = Path.home() / ".continue" / "config.yaml"
    existed = path.exists()
    data = yaml_load(path)
    entries = data.get("models") if isinstance(data.get("models"), list) else []
    kept = [
        entry
        for entry in entries
        if not (isinstance(entry, dict) and str(entry.get("name", "")).startswith("OFU VPS"))
    ]
    if undo:
        if len(kept) == len(entries):
            raise RuntimeError("Continue is not configured with this gateway")
        data["models"] = kept
    else:
        if not existed:
            data = {"name": "Local Assistant", "version": "1.0.0", "schema": "v1"}
        data["models"] = kept + continue_entries(cfg, models)
    return [{"path": path, "content": yaml_dump(data)}]


# --- Aider ----------------------------------------------------------------


def aider_plan(cfg: dict, models: dict, model: str, undo: bool = False) -> list[dict]:
    path = Path.home() / ".aider.conf.yml"
    data = yaml_load(path)
    if undo:
        if data.get("openai-api-base") != cfg["base_url"]:
            raise RuntimeError("Aider is not configured with this gateway")
        for key in ("openai-api-base", "openai-api-key", "model"):
            data.pop(key, None)
    else:
        data["openai-api-base"] = cfg["base_url"]
        data["openai-api-key"] = cfg["api_key"]
        data["model"] = "openai/" + model
    return [{"path": path, "content": yaml_dump(data)}]


# --- OpenClaw -------------------------------------------------------------


def openclaw_plan(cfg: dict, models: dict, model: str, undo: bool = False) -> list[dict]:
    path = Path.home() / ".openclaw" / "config.json"
    data = read_json_file(path)
    if data is None:
        data = {}
    models_section = data.get("models") if isinstance(data.get("models"), dict) else {}
    providers = models_section.get("providers") if isinstance(models_section.get("providers"), dict) else {}
    if undo:
        if PROVIDER_ID not in providers:
            raise RuntimeError("OpenClaw is not configured with ofu-vps")
        providers.pop(PROVIDER_ID, None)
    else:
        entries = []
        for model_id, info in models.items():
            entry = {"id": model_id, "name": pretty_name(model_id)}
            if info["context"]:
                entry["contextWindow"] = info["context"]
            if info["output"]:
                entry["maxTokens"] = info["output"]
            entries.append(entry)
        providers[PROVIDER_ID] = {
            "baseUrl": cfg["base_url"],
            "apiKey": cfg["api_key"],
            "api": "openai-completions",
            "models": entries,
        }
    models_section["providers"] = providers
    data["models"] = models_section
    return [{"path": path, "content": dump_json(data)}]


PLANNERS = {
    "opencode": opencode_plan,
    "hermes": hermes_plan,
    "claude-code": claude_plan,
    "codex": codex_plan,
    "cline": cline_plan,
    "continue": continue_plan,
    "aider": aider_plan,
    "openclaw": openclaw_plan,
}


# --- Status, previews and the HTTP API ------------------------------------


def candidate_paths(agent_id: str) -> list[Path]:
    home = Path.home()
    return {
        "opencode": [home / ".config" / "opencode" / "opencode.json", home / ".config" / "opencode" / "opencode.jsonc"],
        "hermes": [home / ".hermes" / "config.yaml"],
        "claude-code": [home / ".claude" / "settings.json"],
        "codex": [home / ".codex" / "config.toml"],
        "cline": [home / ".cline" / "data" / "settings" / "providers.json"],
        "continue": [home / ".continue" / "config.yaml"],
        "aider": [home / ".aider.conf.yml"],
        "openclaw": [home / ".openclaw" / "config.json"],
    }.get(agent_id, [])


def configured(agent_id: str, cfg: dict, models: dict, model: str) -> bool:
    try:
        if agent_id not in PLANNERS:
            return False
        if agent_id == "opencode":
            for path in candidate_paths("opencode"):
                if not path.exists():
                    continue
                data = read_json_file(path) or {}
                root = "providers" if ("providers" in data and "provider" not in data) else "provider"
                providers = data.get(root) if isinstance(data.get(root), dict) else {}
                provider = providers.get(PROVIDER_ID) if isinstance(providers.get(PROVIDER_ID), dict) else {}
                settings = provider.get("settings") if isinstance(provider.get("settings"), dict) else provider.get("options")
                if isinstance(settings, dict) and settings.get("baseURL") == cfg["base_url"]:
                    return True
            return False
        if agent_id == "hermes":
            data = yaml_load(Path.home() / ".hermes" / "config.yaml")
            providers = data.get("providers") if isinstance(data.get("providers"), dict) else {}
            return PROVIDER_ID in providers
        if agent_id == "claude-code":
            data = read_json_file(Path.home() / ".claude" / "settings.json") or {}
            env = data.get("env") if isinstance(data.get("env"), dict) else {}
            return env.get("ANTHROPIC_BASE_URL") == cfg["anthropic_base_url"] and env.get("ANTHROPIC_AUTH_TOKEN") == cfg["api_key"]
        if agent_id == "codex":
            path = Path.home() / ".codex" / "config.toml"
            if not path.exists():
                return False
            text = path.read_text(encoding="utf-8")
            return "[model_providers.ofu-vps]" in text and cfg["base_url"] in text
        if agent_id == "cline":
            data = read_json_file(Path.home() / ".cline" / "data" / "settings" / "providers.json") or {}
            providers = data.get("providers") if isinstance(data.get("providers"), dict) else {}
            current = providers.get("openai-compatible") if isinstance(providers.get("openai-compatible"), dict) else {}
            return current.get("baseUrl") == cfg["base_url"] and current.get("apiKey") == cfg["api_key"]
        if agent_id == "continue":
            data = yaml_load(Path.home() / ".continue" / "config.yaml")
            entries = data.get("models") if isinstance(data.get("models"), list) else []
            return any(isinstance(entry, dict) and str(entry.get("name", "")).startswith("OFU VPS") for entry in entries)
        if agent_id == "aider":
            data = yaml_load(Path.home() / ".aider.conf.yml")
            return data.get("openai-api-base") == cfg["base_url"] and data.get("openai-api-key") == cfg["api_key"]
        if agent_id == "openclaw":
            data = read_json_file(Path.home() / ".openclaw" / "config.json") or {}
            section = data.get("models") if isinstance(data.get("models"), dict) else {}
            providers = section.get("providers") if isinstance(section.get("providers"), dict) else {}
            return PROVIDER_ID in providers
    except Exception:
        return False
    return False


def agents_view(cfg: dict) -> list[dict]:
    view: list[dict] = []
    for agent in AGENTS:
        paths = [path for path in candidate_paths(agent["id"]) if path.exists()]
        if not paths:
            paths = candidate_paths(agent["id"])[:1]
        view.append(
            {
                **agent,
                "configured": configured(agent["id"], cfg, {}, "auto"),
                "paths": [tilde(path) for path in paths],
            }
        )
    return view


def preview_payload(agent_id: str, cfg: dict, models: dict, model: str) -> dict:
    agent = AGENT_BY_ID[agent_id]
    files: list[dict] = []
    notes: list[str] = []
    if agent_id == "generic":
        text = (
            f"Base URL (OpenAI Chat / Responses): {cfg['base_url']}\n"
            f"Base URL (Anthropic Messages): {cfg['anthropic_base_url']}\n"
            f"API key: {cfg['api_key']}\n"
            f"Model: {model}\n"
        )
        files.append({"path": "Any OpenAI-compatible agent", "content": text})
    elif agent_id == "opencode":
        sample = {
            "provider": {
                PROVIDER_ID: {
                    "npm": "@ai-sdk/openai-compatible",
                    "name": PROVIDER_NAME,
                    "options": {"baseURL": cfg["base_url"], "apiKey": cfg["api_key"]},
                    "models": {
                        model: {"name": pretty_name(model)},
                        "…": f"all {len(models)} models are registered",
                    },
                }
            }
        }
        files.append({"path": "~/.config/opencode/opencode.json (merged)", "content": dump_json(sample)})
        notes.append(f"Both opencode.json and opencode.jsonc (when present) get all {len(models)} models.")
    elif agent_id == "hermes":
        block = {
            "providers": {PROVIDER_ID: hermes_provider(cfg, models)},
            "model": {"provider": "custom:" + PROVIDER_ID, "default": model},
        }
        files.append({"path": "~/.hermes/config.yaml (merged)", "content": yaml_dump(block)})
        notes.append(f"All {len(models)} models are listed in providers.{PROVIDER_ID}.models.")
    elif agent_id == "claude-code":
        block = {
            "env": {
                "ANTHROPIC_BASE_URL": cfg["anthropic_base_url"],
                "ANTHROPIC_AUTH_TOKEN": cfg["api_key"],
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": model,
                "ANTHROPIC_DEFAULT_SONNET_MODEL": model,
                "ANTHROPIC_DEFAULT_OPUS_MODEL": model,
            }
        }
        files.append({"path": "~/.claude/settings.json (merged)", "content": dump_json(block)})
    elif agent_id == "codex":
        files.append(
            {
                "path": "~/.codex/config.toml (merged)",
                "content": codex_root_block(model) + "\n" + codex_provider_block(cfg),
            }
        )
    elif agent_id == "cline":
        block = {
            "version": 1,
            "lastUsedProvider": "openai-compatible",
            "providers": {
                "openai-compatible": {
                    "provider": "openai-compatible",
                    "apiKey": cfg["api_key"],
                    "model": model,
                    "baseUrl": cfg["base_url"],
                }
            },
        }
        files.append({"path": "~/.cline/data/settings/providers.json (merged)", "content": dump_json(block)})
    elif agent_id == "continue":
        sample = {"models": continue_entries(cfg, {model: models.get(model, fallback_models([], model)[model])})}
        files.append({"path": "~/.continue/config.yaml (merged)", "content": yaml_dump(sample)})
        notes.append(f"All {len(models)} models are added as 'OFU VPS · <id>' entries.")
    elif agent_id == "aider":
        block = {"openai-api-base": cfg["base_url"], "openai-api-key": cfg["api_key"], "model": "openai/" + model}
        files.append({"path": "~/.aider.conf.yml (merged)", "content": yaml_dump(block)})
    elif agent_id == "openclaw":
        block = {
            "models": {
                "providers": {
                    PROVIDER_ID: {
                        "baseUrl": cfg["base_url"],
                        "apiKey": cfg["api_key"],
                        "api": "openai-completions",
                        "models": [{"id": model, "name": pretty_name(model)}],
                    }
                }
            }
        }
        files.append({"path": "~/.openclaw/config.json (merged)", "content": dump_json(block)})
        notes.append(f"All {len(models)} models are listed under models.providers.{PROVIDER_ID}.models.")
    return {"agent": agent_id, "name": agent["name"], "files": files, "notes": notes}


class Handler(BaseHTTPRequestHandler):
    server_version = "proxy-llm-agent-bridge/1"

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        sys.stderr.write("[agent-bridge] %s\n" % (fmt % args))

    def _origin(self):
        origin = self.headers.get("Origin")
        if not origin:
            return None
        return origin if origin in ALLOWED_ORIGINS else False

    def _cors(self, origin) -> None:
        if origin and origin is not False:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")

    def _send(self, status: int, payload: dict, origin=None) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self._cors(origin)
        self.end_headers()
        self.wfile.write(body)

    def _fail(self, status: int, message: str, origin=None) -> None:
        self._send(status, {"error": {"message": message}}, origin)

    def do_OPTIONS(self) -> None:  # noqa: N802
        origin = self._origin()
        if origin is False:
            self._fail(403, "origin not allowed")
            return
        self.send_response(204)
        if origin:
            self._cors(origin)
        if self.headers.get("Access-Control-Request-Private-Network") == "true":
            self.send_header("Access-Control-Allow-Private-Network", "true")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        origin = self._origin()
        if origin is False:
            self._fail(403, "origin not allowed")
            return
        parsed = urlparse(self.path)
        route = parsed.path.rstrip("/") or "/"
        try:
            if route == "/health":
                self._send(200, {"ok": True, "service": "proxy-llm-agent-bridge"}, origin)
                return
            cfg = load_client()
            if route == "/info":
                self._send(
                    200,
                    {
                        "base_url": cfg["base_url"],
                        "anthropic_base_url": cfg["anthropic_base_url"],
                        "api_key_masked": mask(cfg["api_key"]),
                    },
                    origin,
                )
                return
            if route == "/agents":
                self._send(200, {"agents": agents_view(cfg)}, origin)
                return
            if route == "/preview":
                query = parse_qs(parsed.query)
                agent_id = (query.get("agent") or [""])[0]
                if agent_id not in AGENT_BY_ID:
                    raise ValueError("unknown agent")
                model = (query.get("model") or ["auto"])[0] or "auto"
                models = fetch_models(cfg, query.get("models") or [], model)
                self._send(200, preview_payload(agent_id, cfg, models, model), origin)
                return
            self._fail(404, "not found", origin)
        except Exception as exc:
            self._fail(400, str(exc), origin)

    def do_POST(self) -> None:  # noqa: N802
        origin = self._origin()
        if origin is False:
            self._fail(403, "origin not allowed")
            return
        parsed = urlparse(self.path)
        route = parsed.path.rstrip("/") or "/"
        try:
            length = int(self.headers.get("Content-Length") or "0")
            if length > 1_000_000:
                raise ValueError("request body is too large")
            raw = self.rfile.read(length) if length else b"{}"
            body = json.loads(raw.decode("utf-8") or "{}")
            if not isinstance(body, dict):
                raise ValueError("request body must be a JSON object")
            agent_id = str(body.get("agent") or "")
            if agent_id not in AGENT_BY_ID:
                raise ValueError("unknown agent")
            cfg = load_client()
            if route == "/apply":
                if agent_id not in PLANNERS:
                    raise ValueError("this agent has no config file; copy the settings instead")
                model = str(body.get("model") or "auto")
                models = fetch_models(cfg, body.get("models") or [], model)
                with WRITE_LOCK:
                    files = commit(PLANNERS[agent_id](cfg, models, model))
                self._send(200, {"ok": True, "agent": agent_id, "name": AGENT_BY_ID[agent_id]["name"], "files": files}, origin)
                return
            if route == "/undo":
                if agent_id not in PLANNERS:
                    raise ValueError("this agent has no config file to clean")
                with WRITE_LOCK:
                    files = commit(PLANNERS[agent_id](cfg, {}, "", undo=True))
                self._send(200, {"ok": True, "agent": agent_id, "name": AGENT_BY_ID[agent_id]["name"], "files": files}, origin)
                return
            self._fail(404, "not found", origin)
        except Exception as exc:
            self._fail(400, str(exc), origin)


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"[agent-bridge] listening on http://{HOST}:{PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
