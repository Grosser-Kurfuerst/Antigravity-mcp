"""项目与环境适配器：只读配置、稳定排序、受限目标核实与游标分页。"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import files
import limits
import privacy
from ipc import IpcError, parse_json_object
from tasks import CursorStore, Limits, TaskError

MAX_CONFIG_BYTES = 1024 * 1024
ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")
DEFAULT_ENVIRONMENT = {"environment_id": None, "name": "default"}

_DEFAULT_STORE: CursorStore | None = None


class TargetError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass
class Catalog:
    items: dict[str, dict]
    order: list[str]
    conflicts: set[str]
    coverage: str
    reason: str | None


def _default_store() -> CursorStore:
    global _DEFAULT_STORE
    if _DEFAULT_STORE is None:
        _DEFAULT_STORE = CursorStore(limits=Limits())
    return _DEFAULT_STORE


def _parse_project(raw: dict) -> dict:
    project_id = raw.get("id")
    if not isinstance(project_id, str) or not ID_RE.fullmatch(project_id):
        raise ValueError("invalid project id")
    name = raw.get("name", "")
    if not isinstance(name, str):
        raise ValueError("invalid project name")
    name = privacy.shorten_public(name, limits.MAX_TITLE_CHARS)
    environments = [dict(DEFAULT_ENVIRONMENT)]
    if "environments" in raw:
        container = raw["environments"]
        if not isinstance(container, dict):
            raise ValueError("invalid environments")
        if "environments" in container:
            raw_environments = container["environments"]
            if not isinstance(raw_environments, list):
                raise ValueError("invalid environments list")
        else:
            raw_environments = []
        seen: set[str] = set()
        custom: list[dict] = []
        for entry in raw_environments:
            if not isinstance(entry, dict):
                raise ValueError("invalid environment")
            env_id = entry.get("id")
            if not isinstance(env_id, str) or not ID_RE.fullmatch(env_id) or env_id in seen:
                raise ValueError("invalid environment id")
            seen.add(env_id)
            env_name = entry.get("name", "")
            if not isinstance(env_name, str):
                raise ValueError("invalid environment name")
            custom.append({
                "environment_id": env_id,
                "name": privacy.shorten_public(env_name, limits.MAX_TITLE_CHARS),
            })
        custom.sort(key=lambda item: item["environment_id"])
        environments.extend(custom)
    return {"project_id": project_id, "name": name, "environments": environments}


def load_catalog(root: Path | None = None) -> Catalog:
    root = Path.home() if root is None else root
    directory = root / ".gemini" / "config" / "projects"
    names = files.list_dir(directory, root)
    if names is None:
        return Catalog({}, [], set(), "partial", "config_unavailable")
    items: dict[str, dict] = {}
    conflicts: set[str] = set()
    reasons: set[str] = set()
    for name in names:
        if not name.endswith(".json") or Path(name).name != name:
            continue
        raw = files.read_file(directory / name, root, MAX_CONFIG_BYTES)
        if raw is None:
            reasons.add("invalid_config")
            continue
        try:
            config = parse_json_object(raw)
            item = _parse_project(config)
        except (IpcError, ValueError):
            reasons.add("invalid_config")
            continue
        project_id = item["project_id"]
        if project_id in conflicts:
            continue
        if project_id in items:
            if items[project_id] == item:
                continue
            items.pop(project_id, None)
            conflicts.add(project_id)
            reasons.add("duplicate_project_id")
            continue
        items[project_id] = item
    order = sorted(items)
    coverage = "complete" if not reasons else "partial"
    reason = ",".join(sorted(reasons)) if reasons else None
    return Catalog(items, order, conflicts, coverage, reason)


def verify_target(project_id: str, environment_id: str | None = None, *,
                  catalog: Catalog | None = None) -> dict:
    catalog = load_catalog() if catalog is None else catalog
    if project_id in catalog.conflicts:
        raise TargetError("target_unverified", "不能写入存在冲突的项目配置。")
    item = catalog.items.get(project_id)
    if item is None:
        raise TargetError("target_unverified", "无法核实目标项目。")
    if environment_id is not None:
        if not any(env["environment_id"] == environment_id for env in item["environments"]):
            raise TargetError("target_unverified", "无法核实目标环境。")
    return item


def environment_allowed(project_id: str, environment_id: str | None, *,
                        catalog: Catalog | None = None) -> bool:
    catalog = load_catalog() if catalog is None else catalog
    if project_id in catalog.conflicts:
        return False
    item = catalog.items.get(project_id)
    if item is None:
        return True
    if environment_id is None:
        return True
    return any(env["environment_id"] == environment_id for env in item["environments"])


def projects(project_id: str | None = None, page_size: int = 20, cursor: str | None = None,
             *, catalog: Catalog | None = None, store: CursorStore | None = None) -> dict:
    store = _default_store() if store is None else store
    if cursor is not None:
        entry = store.get(cursor, "projects", project_id, page_size)
        ids = list(entry.data.get("ids", []))
        offset = entry.data.get("offset", 0)
        current = load_catalog()
        items: list[dict] = []
        disappeared = False
        for pid in ids[offset:offset + page_size]:
            item = current.items.get(pid)
            if item is None:
                disappeared = True
                continue
            items.append(dict(item))
        next_offset = offset + len(ids[offset:offset + page_size])
        coverage = current.coverage
        reasons = []
        if current.reason:
            reasons.append(current.reason)
        if disappeared:
            coverage = "partial"
            reasons.append("project_disappeared")
        next_cursor = None
        if next_offset < len(ids):
            next_cursor = store.create("projects", project_id, page_size,
                                       {"ids": ids, "offset": next_offset})
        result = {"items": items, "coverage": coverage, "next_cursor": next_cursor}
        if reasons:
            result["reason"] = ",".join(reasons)
        return result
    current = catalog or load_catalog()
    if project_id is not None:
        if project_id in current.conflicts:
            raise TargetError("target_unverified", "不能查询存在冲突的项目配置。")
        item = current.items.get(project_id)
        if item is None:
            raise TargetError("target_unverified", "无法核实目标项目。")
        ids = [project_id]
    else:
        ids = list(current.order)
    page_ids = ids[:page_size]
    items = [dict(current.items[pid]) for pid in page_ids]
    next_cursor = None
    if page_size < len(ids):
        next_cursor = store.create("projects", project_id, page_size,
                                   {"ids": ids, "offset": page_size})
    result = {"items": items, "coverage": current.coverage, "next_cursor": next_cursor}
    if current.reason:
        result["reason"] = current.reason
    return result
