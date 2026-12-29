"""完整正文的增量索引、按步补读、截断对齐与历史前缀验证。"""

from __future__ import annotations

import hashlib
import os
import re
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterator

import ipc
import limits
from storage import files
from storage.records import TranscriptError, canonical_row_digest, trusted_model

OMISSION_MARKER = "…"
PREFIX_VERIFY_CACHE_LIMIT = 16


def retained_fragments(content: str) -> tuple[str, str] | None:
    """从主记录截断文本中提取唯一省略号两侧的保留首尾。"""
    if not isinstance(content, str) or content.count(OMISSION_MARKER) != 1:
        return None
    prefix, suffix = content.split(OMISSION_MARKER)
    if not prefix or not suffix:
        return None
    return prefix, suffix


def align_content(main_content: str, full_content: str, *, truncated: bool,
                  fragment_parser=retained_fragments) -> bool:
    """核对完整正文与主记录：逐字一致，或严格匹配唯一解析出的保留首尾。"""
    if not isinstance(main_content, str) or not isinstance(full_content, str):
        return False
    if full_content == main_content:
        return True
    if not truncated:
        return False
    marker = None
    if "\n<truncated " in main_content:
        marker = re.search(r"\n<truncated ([1-9][0-9]*) bytes>\n", main_content)
        if not marker or main_content.count("\n<truncated ") != 1:
            return False
        fragments = main_content[:marker.start()], main_content[marker.end():]
    else:
        try:
            fragments = fragment_parser(main_content)
        except Exception:
            return False
    if not isinstance(fragments, tuple) or len(fragments) != 2:
        return False
    prefix, suffix = fragments
    if not isinstance(prefix, str) or not isinstance(suffix, str):
        return False
    if not prefix or not suffix:
        return False
    if not full_content.startswith(prefix) or not full_content.endswith(suffix):
        return False
    if marker:
        omitted = full_content[len(prefix):-len(suffix)]
        return str(len(omitted.encode("utf-8"))) == marker[1]
    return len(full_content) > len(prefix) + len(suffix)


@dataclass(frozen=True)
class FileWitness:
    file_name: str
    dev: int
    ino: int
    size: int
    mtime_ns: int
    digest: str = ""
    # 仅保存已读步骤行的规范摘要，用于发现追加的同号冲突副本，不保留全文。
    step_digests: tuple[tuple[int, str], ...] = ()


@dataclass(frozen=True)
class _FullRowInfo:
    offset: int
    length: int
    digest: str


@dataclass
class _FullIndex:
    dev: int
    ino: int
    observed_size: int
    observed_mtime_ns: int
    observed_ctime_ns: int
    indexed_size: int
    digest: str
    rows: dict[int, _FullRowInfo]
    conflicts: set[int]
    duplicates: dict[int, list[_FullRowInfo]] = field(default_factory=dict)
    invalid_offsets: list[int] = field(default_factory=list)
    max_line_length: int = 0


class FullTextReader:
    """每个会话读取器独享一份索引。观察候选失效时整体恢复索引和前缀证明。"""

    def __init__(self, root: Path, full_path: Path):
        self.root = root
        self.full_path = full_path
        self._last_full_witness: FileWitness | None = None
        self._full_witnesses: list[FileWitness] = []
        self._full_index: _FullIndex | None = None
        self._prefix_cache: OrderedDict[tuple, bool] = OrderedDict()
        self._prefix_proofs: set[tuple] = set()

    @staticmethod
    def _witness_core(witness: FileWitness) -> tuple:
        pairs = witness.step_digests
        if not isinstance(pairs, tuple):
            pairs = ()
        normalized = tuple(sorted(
            (step, digest) for step, digest in pairs
            if type(step) is int and isinstance(digest, str)))
        return (witness.file_name, witness.dev, witness.ino, witness.size,
                witness.mtime_ns, witness.digest, normalized)

    def capture_full_index(self):
        """返回全文索引、验证缓存与前缀证明快照，供观察版本未确认时整体回滚。"""
        return (self._full_index, list(self._prefix_cache.items()),
                set(self._prefix_proofs))

    def restore_full_index(self, snapshot) -> None:
        if (isinstance(snapshot, tuple) and len(snapshot) == 3
                and (snapshot[0] is None or isinstance(snapshot[0], _FullIndex))
                and isinstance(snapshot[1], list)
                and isinstance(snapshot[2], set)):
            self._full_index = snapshot[0]
            self._prefix_cache = OrderedDict(snapshot[1])
            self._prefix_proofs = set(snapshot[2])

    def reset_full_witnesses(self) -> None:
        self._full_witnesses = []
        self._last_full_witness = None

    def full_witnesses(self) -> tuple[FileWitness, ...]:
        return tuple(self._full_witnesses)

    def full_witness(self) -> FileWitness | None:
        return self._last_full_witness

    def verify_full_witness(self, witness: FileWitness | None) -> bool:
        if not isinstance(witness, FileWitness) or witness.file_name != self.full_path.name:
            return False
        fd = files.open_relative(self.full_path, self.root, directory=False)
        if fd is None:
            return False
        try:
            info = os.fstat(fd)
            if ((info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
                    != (witness.dev, witness.ino, witness.size, witness.mtime_ns)):
                return False
            if info.st_size <= 0:
                return False
            try:
                tail = os.pread(fd, 1, info.st_size - 1)
            except (AttributeError, OSError):
                return False
            return tail == b"\n"
        except OSError:
            return False
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def verify_full_prefix(self, witness: FileWitness | None,
                           trusted: dict[int, str] | None = None) -> bool:
        """确认旧边界前缀未变，并检查纯追加中已采信步骤是否出现冲突副本。"""
        return self.verify_full_prefixes([witness], trusted)

    def verify_full_prefixes(self, witnesses,
                             trusted: dict[int, str] | None = None) -> bool:
        """批量单流核对旧边界：复用现状索引与有界验证缓存，只解析新增行。"""
        items = list(witnesses or ())
        if not items:
            return True
        expected: dict[int, str] = {}
        cores: list[tuple] = []
        for witness in items:
            if (not isinstance(witness, FileWitness)
                    or witness.file_name != self.full_path.name
                    or not witness.digest
                    or type(witness.size) is not int or witness.size < 0
                    or type(witness.dev) is not int
                    or type(witness.ino) is not int
                    or type(witness.mtime_ns) is not int):
                return False
            if isinstance(witness.step_digests, tuple):
                for item in witness.step_digests:
                    if (isinstance(item, tuple) and len(item) == 2
                            and type(item[0]) is int and isinstance(item[1], str)):
                        expected[item[0]] = item[1]
            cores.append(self._witness_core(witness))
        if isinstance(trusted, dict):
            for step, digest in trusted.items():
                if type(step) is int and isinstance(digest, str):
                    expected[step] = digest
        identities = {(w.dev, w.ino) for w in items}
        if len(identities) != 1:
            return False
        dev, ino = next(iter(identities))
        sizes = sorted({w.size for w in items})
        min_size = sizes[0]
        max_size = sizes[-1]
        key_tail = (tuple(sorted(set(cores))),
                    tuple(sorted(expected.items())),
                    limits.MAX_TRANSCRIPT_BYTES, limits.MAX_TRANSCRIPT_LINE_BYTES)
        fd = files.open_relative(self.full_path, self.root, directory=False)
        if fd is None:
            return False
        try:
            before = os.fstat(fd)
            if before.st_size > limits.MAX_TRANSCRIPT_BYTES:
                return False
            if ((before.st_dev, before.st_ino) != (dev, ino)
                    or max_size > before.st_size):
                return False
            state = (before.st_dev, before.st_ino, before.st_size,
                     before.st_mtime_ns, before.st_ctime_ns)
            cache_key = state + key_tail
            cached = self._prefix_cache.get(cache_key)
            if cached is not None:
                self._prefix_cache.move_to_end(cache_key)
                return cached
            prefix_digests: dict[int, str] = {}
            try:
                index = self._load_full_index(
                    fd, before, "result_incomplete",
                    prefix_sizes=set(sizes), prefix_digests=prefix_digests)
            except (TranscriptError, AttributeError, OSError):
                return False
            after = os.fstat(fd)
            if state != (after.st_dev, after.st_ino, after.st_size,
                         after.st_mtime_ns, after.st_ctime_ns):
                return False
            result = index.max_line_length <= limits.MAX_TRANSCRIPT_LINE_BYTES
            if not result:
                pass
            elif index.indexed_size != before.st_size:
                if before.st_size > min_size:
                    result = False
                else:
                    computed: dict[int, str] = {}
                    try:
                        self._hash_prefix_fd(
                            fd, before.st_size, "result_incomplete",
                            boundaries=set(sizes), boundary_digests=computed)
                    except (TranscriptError, AttributeError, OSError):
                        return False
                    after = os.fstat(fd)
                    if state != (after.st_dev, after.st_ino, after.st_size,
                                 after.st_mtime_ns, after.st_ctime_ns):
                        return False
                    for witness in items:
                        if computed.get(witness.size) != witness.digest:
                            result = False
                            break
            else:
                missing_sizes: set[int] = set()
                for witness in items:
                    core = self._witness_core(witness)
                    if witness.size == index.indexed_size:
                        if witness.digest != index.digest:
                            result = False
                            break
                        self._prefix_proofs.add(core)
                    elif witness.size in prefix_digests:
                        if prefix_digests[witness.size] != witness.digest:
                            result = False
                            break
                        self._prefix_proofs.add(core)
                    elif core in self._prefix_proofs:
                        continue
                    else:
                        missing_sizes.add(witness.size)
                if result and missing_sizes:
                    computed = {}
                    try:
                        self._hash_prefix_fd(
                            fd, max(missing_sizes), "result_incomplete",
                            boundaries=missing_sizes, boundary_digests=computed)
                    except (TranscriptError, AttributeError, OSError):
                        return False
                    after = os.fstat(fd)
                    if state != (after.st_dev, after.st_ino, after.st_size,
                                 after.st_mtime_ns, after.st_ctime_ns):
                        return False
                    for witness in items:
                        if witness.size not in missing_sizes:
                            continue
                        if computed.get(witness.size) != witness.digest:
                            result = False
                            break
                        self._prefix_proofs.add(self._witness_core(witness))
            if result:
                if any(offset >= min_size for offset in index.invalid_offsets):
                    result = False
                else:
                    for step, expected_digest in expected.items():
                        first = index.rows.get(step)
                        if (first is not None and first.offset >= min_size
                                and first.digest != expected_digest):
                            result = False
                            break
                        for extra in index.duplicates.get(step, ()):
                            if (extra.offset >= min_size
                                    and extra.digest != expected_digest):
                                result = False
                                break
                        if not result:
                            break
            self._prefix_cache[cache_key] = result
            self._prefix_cache.move_to_end(cache_key)
            while len(self._prefix_cache) > PREFIX_VERIFY_CACHE_LIMIT:
                self._prefix_cache.popitem(last=False)
            return result
        except (AttributeError, OSError):
            return False
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def _hash_prefix_fd(self, fd: int, size: int, code: str, *,
                        boundaries: set[int] | None = None,
                        boundary_digests: dict[int, str] | None = None) -> "hashlib._Hash":
        digest = hashlib.sha256()
        if boundaries and boundary_digests is not None and 0 in boundaries:
            boundary_digests[0] = digest.hexdigest()
        targets = sorted(value for value in (boundaries or ()) if 0 < value <= size)
        target_index = 0
        offset = 0
        while offset < size:
            limit = targets[target_index] if target_index < len(targets) else size
            want = min(65536, limit - offset)
            chunk = os.pread(fd, want, offset)
            if not chunk:
                raise TranscriptError(code, "完整正文在读取期间发生变化。")
            digest.update(chunk)
            offset += len(chunk)
            while (target_index < len(targets)
                   and targets[target_index] == offset):
                if boundary_digests is not None:
                    boundary_digests[targets[target_index]] = digest.hexdigest()
                target_index += 1
        return digest

    def _scan_full_range(self, fd: int, start: int, end: int,
                         hasher, rows: dict[int, _FullRowInfo],
                         conflicts: set[int], code: str,
                         *, wanted: set[int] | None = None,
                         captured: dict[int, dict] | None = None,
                         duplicates: dict[int, list[_FullRowInfo]] | None = None,
                         invalid_offsets: list[int] | None = None,
                         boundaries: set[int] | None = None,
                         boundary_digests: dict[int, str] | None = None,
                         max_line_length: int = 0) -> tuple[int, str, int]:
        if boundaries and boundary_digests is not None and start == 0 and 0 in boundaries:
            boundary_digests[0] = hasher.hexdigest()
        pos = start
        pending = bytearray()
        line_start = start
        while pos < end:
            want = min(65536, end - pos)
            try:
                chunk = os.pread(fd, want, pos)
            except OSError:
                raise TranscriptError(code, "完整正文不可用。") from None
            if not chunk:
                raise TranscriptError(code, "完整正文不可用。")
            chunk_start = pos
            pos += len(chunk)
            consumed = 0
            while True:
                newline = chunk.find(b"\n", consumed)
                if newline < 0:
                    if not pending:
                        line_start = chunk_start + consumed
                    pending.extend(chunk[consumed:])
                    if len(pending) > limits.MAX_TRANSCRIPT_LINE_BYTES:
                        raise TranscriptError(code, "会话记录行无效。")
                    break
                piece = chunk[consumed:newline]
                if not pending:
                    line_start = chunk_start + consumed
                pending.extend(piece)
                line_bytes = bytes(pending)
                pending.clear()
                if not line_bytes or len(line_bytes) > limits.MAX_TRANSCRIPT_LINE_BYTES:
                    raise TranscriptError(code, "会话记录行无效。")
                if len(line_bytes) > max_line_length:
                    max_line_length = len(line_bytes)
                try:
                    row = ipc.parse_json_object(line_bytes)
                except ipc.IpcError:
                    raise TranscriptError(code, "完整正文不可用。") from None
                try:
                    digest = canonical_row_digest(row)
                except (TypeError, ValueError, RecursionError):
                    raise TranscriptError(code, "完整正文无法规范化。") from None
                row_length = len(line_bytes) + 1
                idx = row.get("step_index")
                row_info = _FullRowInfo(line_start, row_length, digest)
                if type(idx) is int and idx >= 0:
                    existing = rows.get(idx)
                    if existing is None:
                        rows[idx] = row_info
                    else:
                        if duplicates is not None:
                            duplicates.setdefault(idx, []).append(row_info)
                        if existing.digest != digest:
                            conflicts.add(idx)
                    if (wanted is not None and captured is not None
                            and idx in wanted and idx not in captured):
                        captured[idx] = row
                elif invalid_offsets is not None:
                    invalid_offsets.append(line_start)
                hasher.update(line_bytes)
                hasher.update(b"\n")
                line_end = chunk_start + newline + 1
                if boundaries and line_end in boundaries and boundary_digests is not None:
                    boundary_digests[line_end] = hasher.hexdigest()
                line_start = line_end
                consumed = newline + 1
        return line_start, hasher.hexdigest(), max_line_length

    def _load_full_index(self, fd: int, info: os.stat_result,
                         code: str = "result_incomplete", *,
                         wanted: set[int] | None = None,
                         captured: dict[int, dict] | None = None,
                         prefix_sizes: set[int] | None = None,
                         prefix_digests: dict[int, str] | None = None) -> _FullIndex:
        if info.st_size > limits.MAX_TRANSCRIPT_BYTES:
            raise TranscriptError("resource_limit", "完整正文超过限制。")
        current = self._full_index
        if current is not None and (info.st_dev, info.st_ino) == (current.dev, current.ino):
            if (info.st_size == current.observed_size
                    and info.st_mtime_ns == current.observed_mtime_ns
                    and info.st_ctime_ns == current.observed_ctime_ns):
                return current
            if info.st_size >= current.indexed_size:
                hasher = self._hash_prefix_fd(
                    fd, current.indexed_size, code,
                    boundaries=prefix_sizes, boundary_digests=prefix_digests)
                if hasher.hexdigest() == current.digest:
                    rows = dict(current.rows)
                    conflicts = set(current.conflicts)
                    duplicates = {idx: list(values)
                                  for idx, values in current.duplicates.items()}
                    invalid_offsets = list(current.invalid_offsets)
                    max_line_length = current.max_line_length
                    self._prefix_proofs = {
                        core for core in self._prefix_proofs
                        if (core[1], core[2]) == (info.st_dev, info.st_ino)
                        and core[3] <= current.indexed_size
                    }
                    indexed_size, new_digest, max_line_length = self._scan_full_range(
                        fd, current.indexed_size, info.st_size,
                        hasher, rows, conflicts, code,
                        wanted=wanted, captured=captured,
                        duplicates=duplicates, invalid_offsets=invalid_offsets,
                        boundaries=prefix_sizes, boundary_digests=prefix_digests,
                        max_line_length=max_line_length)
                    index = _FullIndex(
                        info.st_dev, info.st_ino, info.st_size,
                        info.st_mtime_ns, info.st_ctime_ns, indexed_size,
                        new_digest, rows, conflicts, duplicates, invalid_offsets,
                        max_line_length)
                    self._full_index = index
                    return index
        self._prefix_proofs.clear()
        hasher = hashlib.sha256()
        rows = {}
        conflicts = set()
        duplicates: dict[int, list[_FullRowInfo]] = {}
        invalid_offsets: list[int] = []
        indexed_size, digest, max_line_length = self._scan_full_range(
            fd, 0, info.st_size, hasher, rows, conflicts, code,
            wanted=wanted, captured=captured,
            duplicates=duplicates, invalid_offsets=invalid_offsets,
            boundaries=prefix_sizes, boundary_digests=prefix_digests)
        index = _FullIndex(
            info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
            info.st_ctime_ns, indexed_size, digest, rows, conflicts,
            duplicates, invalid_offsets, max_line_length)
        self._full_index = index
        return index

    def _read_indexed_row(self, fd: int, index: _FullIndex,
                          info: os.stat_result, step_index: int,
                          main_row: dict | None, *,
                          captured: dict[int, dict] | None = None) -> dict:
        if info.st_size != index.indexed_size:
            raise TranscriptError("result_incomplete", "完整正文不可用。")
        if step_index in index.conflicts:
            raise TranscriptError("result_incomplete", "完整正文存在冲突。")
        row_info = index.rows.get(step_index)
        if row_info is None:
            raise TranscriptError("result_incomplete", "完整正文缺失。")
        cached = captured.get(step_index) if captured is not None else None
        if cached is not None:
            row = cached
            row_digest = row_info.digest
        else:
            try:
                raw = os.pread(fd, row_info.length, row_info.offset)
            except (AttributeError, OSError):
                raise TranscriptError("result_incomplete", "完整正文不可用。") from None
            if len(raw) != row_info.length:
                raise TranscriptError("result_incomplete", "完整正文在读取期间发生变化。")
            try:
                line = raw[:-1] if raw.endswith(b"\n") else raw
                row = ipc.parse_json_object(line)
            except ipc.IpcError:
                raise TranscriptError("result_incomplete", "完整正文不可用。") from None
            try:
                row_digest = canonical_row_digest(row)
            except (TypeError, ValueError, RecursionError):
                raise TranscriptError("result_incomplete", "完整正文无法规范化。") from None
            if row_digest != row_info.digest:
                raise TranscriptError("result_incomplete", "完整正文存在冲突。")
        aligned = self._align_full_row(row, main_row)
        witness = FileWitness(
            file_name=self.full_path.name,
            dev=info.st_dev,
            ino=info.st_ino,
            size=info.st_size,
            mtime_ns=info.st_mtime_ns,
            digest=index.digest,
            step_digests=((step_index, row_digest),),
        )
        self._last_full_witness = witness
        self._full_witnesses.append(witness)
        return aligned

    @contextmanager
    def batch(self, requests: list[tuple[int, dict | None]] | None = None
              ) -> Iterator[Callable[[int, dict | None], dict]]:
        """在同一个文件快照上逐行读取，退出时复核文件身份。历史回放不缓存整批正文。"""
        fd = files.open_relative(self.full_path, self.root, directory=False)
        if fd is None:
            raise TranscriptError("result_incomplete", "完整正文缺失。")
        try:
            try:
                before = os.fstat(fd)
            except OSError:
                raise TranscriptError("result_incomplete", "完整正文不可用。") from None
            witness_start = len(self._full_witnesses)
            capture = None
            if requests and len(requests) <= 4:
                steps = {step for step, _ in requests if type(step) is int and step >= 0}
                if len(steps) == len(requests):
                    capture = steps
            captured = {} if capture else None
            index = self._load_full_index(
                fd, before, "result_incomplete", wanted=capture, captured=captured)

            def lookup(step: int, main: dict | None) -> dict:
                if type(step) is not int or step < 0:
                    raise TranscriptError("result_incomplete", "步骤号无效。")
                return self._read_indexed_row(
                    fd, index, before, step, main, captured=captured)

            yield lookup
            try:
                after = os.fstat(fd)
            except OSError:
                raise TranscriptError("result_incomplete", "完整正文不可用。") from None
            if ((before.st_dev, before.st_ino, before.st_size,
                 before.st_mtime_ns, before.st_ctime_ns)
                    != (after.st_dev, after.st_ino, after.st_size,
                        after.st_mtime_ns, after.st_ctime_ns)):
                raise TranscriptError("result_incomplete",
                                      "完整正文在读取期间发生变化。")
            if requests is not None and index.indexed_size == before.st_size:
                for witness in self._full_witnesses[witness_start:]:
                    if ((witness.dev, witness.ino, witness.size)
                            == (before.st_dev, before.st_ino, before.st_size)):
                        self._prefix_proofs.add(self._witness_core(witness))
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def read_full_many(self, requests: list[tuple[int, dict | None]]) -> list[dict]:
        if not requests:
            return []
        self._last_full_witness = None
        with self.batch(requests) as lookup:
            return [lookup(step, row) for step, row in requests]

    def _align_full_row(self, row: dict, main_row: dict | None) -> dict:
        if (not all(isinstance(row.get(key), str) for key in ("source", "type", "status"))
                or not isinstance(row.get("content"), str)):
            raise TranscriptError("result_incomplete", "完整正文记录无效。")
        full_truncated = row.get("truncated_fields", [])
        if (not isinstance(full_truncated, list)
                or not all(isinstance(v, str) for v in full_truncated)):
            raise TranscriptError("result_incomplete", "完整正文截断信息无效。")
        if full_truncated:
            raise TranscriptError("result_incomplete", "完整正文仍被截断。")
        full_tools = row.get("tool_calls")
        if full_tools is not None and not isinstance(full_tools, list):
            raise TranscriptError("result_incomplete", "工具调用信息无效。")
        full_model = trusted_model(row.get("model"))
        if main_row is None:
            aligned = dict(row)
            if full_model is None:
                aligned.pop("model", None)
            else:
                aligned["model"] = full_model
            return aligned
        if not isinstance(main_row, dict):
            raise TranscriptError("result_incomplete", "主记录正文无效。")
        full_step = row.get("step_index")
        main_step = main_row.get("step_index")
        if (type(full_step) is not int or full_step < 0
                or type(main_step) is not int or main_step < 0
                or full_step != main_step):
            raise TranscriptError("result_incomplete", "完整正文与主记录步骤冲突。")
        for key in ("source", "type", "status"):
            if not isinstance(main_row.get(key), str) or row.get(key) != main_row.get(key):
                raise TranscriptError("result_incomplete", "完整正文与主记录冲突。")
        main_tools = main_row.get("tool_calls")
        if main_tools is not None and not isinstance(main_tools, list):
            raise TranscriptError("result_incomplete", "工具调用信息无效。")
        if (main_tools or []) != (full_tools or []):
            raise TranscriptError("result_incomplete", "完整正文与主记录冲突。")
        main_truncated = main_row.get("truncated_fields", [])
        if (not isinstance(main_truncated, list)
                or not all(isinstance(v, str) for v in main_truncated)
                or any(field != "content" for field in main_truncated)):
            raise TranscriptError("result_incomplete", "主记录截断信息无效。")
        main_content = main_row.get("content", "")
        if not isinstance(main_content, str):
            raise TranscriptError("result_incomplete", "主记录正文无效。")
        if not align_content(main_content, row["content"],
                             truncated="content" in main_truncated):
            raise TranscriptError("result_incomplete", "完整正文与主记录内容冲突。")
        main_model = trusted_model(main_row.get("model"))
        if main_model is not None and full_model is not None and main_model != full_model:
            raise TranscriptError("result_incomplete", "完整正文与主记录模型冲突。")
        selected_model = full_model or main_model
        aligned = dict(row)
        if selected_model is None:
            aligned.pop("model", None)
        else:
            aligned["model"] = selected_model
        return aligned
