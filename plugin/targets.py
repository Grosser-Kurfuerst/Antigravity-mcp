"""项目与环境适配器：只读配置、稳定排序、受限目标核实、列表分页与游标。"""

from __future__ import annotations

import asyncio
import secrets
import time
from dataclasses import dataclass
from pathlib import Path

import files
import limits
import privacy
import protocol
from ipc import IpcError, parse_json_object

MAX_CONFIG_BYTES = 1024 * 1024
ID_RE = protocol.ID_RE
DEFAULT_ENVIRONMENT = {"environment_id": None, "name": "default"}


class TargetError(Exception):
    def __init__(self, code: str, message: str, extra: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.extra = dict(extra or {})


@dataclass
class Catalog:
    items: dict[str, dict]
    order: list[str]
    conflicts: set[str]
    coverage: str
    reason: str | None


@dataclass
class CursorEntry:
    op: str
    project_id: str | None
    page_size: int
    data: dict
    extra: dict
    last_used: float


class CursorStore:
    """按实例持有的有界分页游标；不接受跨实例复用。"""

    def __init__(self, *, limits=None, clock=None):
        self.limits = limits
        self.clock = time.monotonic if clock is None else clock
        self._entries: dict[str, CursorEntry] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def _max_cursors(self) -> int:
        if self.limits is not None:
            return self.limits.max_cursors
        return limits.MAX_CURSORS

    def _idle_seconds(self) -> float:
        if self.limits is not None:
            return self.limits.cursor_idle_seconds
        return limits.CURSOR_IDLE_SECONDS

    def create(self, op: str, project_id: str | None, page_size: int,
               data: dict, *, extra: dict | None = None) -> str:
        now = self.clock()
        self._purge(now)
        while len(self._entries) >= max(1, self._max_cursors()):
            oldest = min(self._entries, key=lambda key: self._entries[key].last_used)
            self._entries.pop(oldest, None)
        token = secrets.token_hex(16)
        self._entries[token] = CursorEntry(op, project_id, page_size, dict(data),
                                           dict(extra or {}), now)
        return token

    def _purge(self, now: float) -> None:
        expired = [key for key, entry in self._entries.items()
                   if now - entry.last_used >= self._idle_seconds()]
        for key in expired:
            self._entries.pop(key, None)

    def get(self, token: str, op: str, project_id: str | None,
            page_size: int) -> CursorEntry:
        message = "游标无效或已失效，请从第一页重新查询。"
        if not isinstance(token, str) or not token:
            raise TargetError("invalid_cursor", message)
        entry = self._entries.get(token)
        if entry is None:
            raise TargetError("invalid_cursor", message)
        now = self.clock()
        if now - entry.last_used >= self._idle_seconds():
            self._entries.pop(token, None)
            raise TargetError("invalid_cursor", message)
        if entry.op != op or entry.project_id != project_id or entry.page_size != page_size:
            raise TargetError("invalid_cursor", message)
        entry.last_used = now
        return entry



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
    """同步项目分页辅助；调用方需要游标时显式提供实例级 store。"""
    if cursor is not None:
        if store is None:
            raise TargetError("invalid_cursor", "游标无效或已失效，请从第一页重新查询。")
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
        if store is None:
            store = CursorStore()
        next_cursor = store.create("projects", project_id, page_size,
                                   {"ids": ids, "offset": page_size})
    result = {"items": items, "coverage": current.coverage, "next_cursor": next_cursor}
    if current.reason:
        result["reason"] = current.reason
    return result


class TargetService:
    """实例级目标查询：异步配置扫描、跨页回退、环境校验和分页游标。"""

    def __init__(self, *, get_conversation, list_conversations, store: CursorStore,
                 catalog_loader=None, mark_known=None):
        self._get_conversation = get_conversation
        self._list_conversations = list_conversations
        self.store = store
        self._catalog_loader = catalog_loader
        self._mark_known = mark_known

    async def load_catalog(self) -> Catalog:
        loader = load_catalog if self._catalog_loader is None else self._catalog_loader
        return await asyncio.to_thread(loader)

    @staticmethod
    def _valid_id(value) -> bool:
        return protocol.valid_id(value)

    async def verify_project_via_list(self, project_id: str,
                                      environment_id: str | None, *,
                                      first_page=None, page_size: int = 20,
                                      stop_after_first: bool = True,
                                      stop_after_page: bool = False) -> list:
        page = (first_page if first_page is not None
                else await self._list_conversations(project_id, page_size, None))
        verified: list = []
        seen_tokens: set[str] = set()
        while True:
            for item in page.items:
                cid = item.get("conversation_id")
                if not self._valid_id(cid):
                    continue
                try:
                    conversation = await self._get_conversation(cid)
                except Exception as exc:
                    if getattr(exc, "code", None) == "upstream_unavailable":
                        raise
                    continue
                if conversation.project_id != project_id:
                    continue
                if environment_id is not None and conversation.environment_id != environment_id:
                    continue
                verified.append(conversation)
                if stop_after_first:
                    return verified
            if verified and stop_after_page:
                return verified
            token = page.next_token
            if not isinstance(token, str) or not token or token in seen_tokens:
                break
            seen_tokens.add(token)
            page = await self._list_conversations(project_id, page_size, token)
        return verified

    async def _projects_fallback(self, project_id: str,
                                 catalog: Catalog) -> tuple[dict, str]:
        verified = await self.verify_project_via_list(
            project_id, None, page_size=20, stop_after_first=False,
            stop_after_page=True)
        if not verified:
            raise TargetError("target_unverified", "无法核实目标项目。")
        environments: set[str | None] = {None}
        for conversation in verified:
            environments.add(conversation.environment_id)
        env_items = [{"environment_id": None, "name": "default"}]
        for env in sorted(env for env in environments if env is not None):
            env_items.append({"environment_id": env, "name": ""})
        item = {"project_id": project_id, "name": "", "environments": env_items}
        return item, catalog.reason or "config_unavailable"

    def _mark_page_known(self, page) -> None:
        if not callable(self._mark_known):
            return
        for item in page.items:
            cid = item.get("conversation_id")
            if self._valid_id(cid):
                self._mark_known(cid)

    async def projects(self, args: dict) -> dict:
        project_id = args.get("project_id")
        page_size = args.get("page_size", protocol.DEFAULT_PAGE_SIZE)
        cursor = args.get("cursor")
        if cursor is not None:
            entry = self.store.get(cursor, "projects", project_id, page_size)
            ids = list(entry.data.get("ids", []))
            offset = entry.data.get("offset", 0)
            current = await self.load_catalog()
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
                next_cursor = self.store.create(
                    "projects", project_id, page_size,
                    {"ids": ids, "offset": next_offset})
            result = {"items": items, "coverage": coverage,
                      "next_cursor": next_cursor}
            if reasons:
                result["reason"] = ",".join(reasons)
            return result
        catalog = await self.load_catalog()
        if project_id is not None:
            if project_id in catalog.conflicts:
                raise TargetError("target_unverified", "不能查询存在冲突的项目配置。")
            if project_id not in catalog.items:
                item, reason = await self._projects_fallback(project_id, catalog)
                return {
                    "items": [item],
                    "coverage": "partial",
                    "next_cursor": None,
                    "reason": reason,
                }
        return projects(project_id, page_size, None,
                        catalog=catalog, store=self.store)

    async def sessions(self, args: dict) -> dict:
        project_id = args["project_id"]
        page_size = args.get("page_size", protocol.DEFAULT_PAGE_SIZE)
        cursor = args.get("cursor")
        if cursor is not None:
            entry = self.store.get(cursor, "sessions", project_id, page_size)
            upstream_token = entry.data.get("upstream_token")
            if not isinstance(upstream_token, str) or not upstream_token:
                raise TargetError("invalid_cursor", "游标无效或已失效，请从第一页重新查询。")
            reasons: list[str] = []
            if entry.extra.get("config_project"):
                catalog = await self.load_catalog()
                if project_id not in catalog.items:
                    reasons.append("project_disappeared")
            page = await self._list_conversations(
                project_id, page_size, upstream_token)
            self._mark_page_known(page)
            if page.partial_reason:
                reasons.append(page.partial_reason)
            data = {
                "items": page.items,
                "coverage": "partial" if reasons else "complete",
                "next_cursor": None,
            }
            if reasons:
                data["reason"] = ",".join(dict.fromkeys(reasons))
            if page.next_token:
                data["next_cursor"] = self.store.create(
                    "sessions", project_id, page_size,
                    {"upstream_token": page.next_token},
                    extra={"config_project": bool(entry.extra.get("config_project"))},
                )
            return data
        catalog = await self.load_catalog()
        if project_id in catalog.conflicts:
            raise TargetError("target_unverified", "不能写入存在冲突的项目配置。")
        config_project = project_id in catalog.items
        if config_project:
            verify_target(project_id, None, catalog=catalog)
            page = await self._list_conversations(project_id, page_size, None)
        else:
            page = await self._list_conversations(project_id, page_size, None)
            verified = await self.verify_project_via_list(
                project_id, None, first_page=page, page_size=page_size,
                stop_after_first=True)
            if not verified:
                raise TargetError("target_unverified", "无法核实目标项目。")
        self._mark_page_known(page)
        data = {
            "items": page.items,
            "coverage": "partial" if page.partial_reason else "complete",
            "next_cursor": None,
        }
        if page.partial_reason:
            data["reason"] = page.partial_reason
        if page.next_token:
            data["next_cursor"] = self.store.create(
                "sessions", project_id, page_size,
                {"upstream_token": page.next_token},
                extra={"config_project": config_project},
            )
        return data

    async def resolve_project(self, project_id: str, environment_id: str | None, *,
                             need_environment: bool) -> bool:
        catalog = await self.load_catalog()
        if project_id in catalog.conflicts:
            raise TargetError("target_unverified", "不能写入存在冲突的项目配置。")
        if project_id in catalog.items:
            verify_target(
                project_id, environment_id if need_environment else None,
                catalog=catalog)
            return True
        verified = await self.verify_project_via_list(
            project_id, environment_id if need_environment else None,
            page_size=20, stop_after_first=True)
        if not verified:
            raise TargetError("target_unverified", "无法核实目标项目。")
        return False

    async def conversation_exists_allowed(self, project_id: str,
                                          environment_id: str | None) -> None:
        catalog = await self.load_catalog()
        if project_id in catalog.conflicts:
            raise TargetError("target_unverified", "不能写入存在冲突的项目配置。")
        if not environment_allowed(project_id, environment_id, catalog=catalog):
            raise TargetError("target_unverified", "无法核实目标环境。")
