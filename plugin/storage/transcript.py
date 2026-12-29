"""主记录增量读取、后台取消核验与续发基线。每个会话独享全文读取器。"""

from __future__ import annotations

import hashlib
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path

import ipc
import limits
from hook import conversation_id
from observation.evidence import EvidenceState
from storage import files
from storage.fulltext import FileWitness, FullTextReader
from storage.records import TranscriptError, canceled_task_id, canonical_row_digest, needs_full_row

MESSAGE_NAME = re.compile(r"([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\.json")


@dataclass(frozen=True)
class Baseline:
    conversation_id: str
    last_step: int
    file_name: str | None
    dev: int | None
    ino: int | None
    consumed: int
    digest: str
    pending: frozenset[str]
    input_step: int | None
    reply_step: int | None
    reply_model: str | None
    last_row_digest: str | None = None
    full_witnesses: tuple[FileWitness, ...] = ()
    canceled_background: frozenset[str] = frozenset()

    @classmethod
    def empty(cls, cid: str) -> "Baseline":
        return cls(cid, -1, None, None, None, 0, "", frozenset(), None, None, None)


@dataclass(frozen=True)
class TranscriptCursor:
    conversation_id: str
    file_name: str | None = None
    dev: int | None = None
    ino: int | None = None
    consumed: int = 0
    digest: str = ""
    last_step: int = -1
    last_row_digest: str | None = None
    size: int = 0
    mtime_ns: int = 0
    complete: bool = True
    file_digest: str = ""


@dataclass(frozen=True)
class ClearWitness:
    conversation_id: str
    project_id: str | None
    environment_id: str | None
    cursor: TranscriptCursor
    full_witnesses: tuple[FileWitness, ...] = ()
    ending: str | None = None


@dataclass(frozen=True)
class RefreshResult:
    rows: list[dict]
    complete: bool
    cursor: TranscriptCursor
    missing: bool = False


def cursor_from_baseline(value: Baseline) -> TranscriptCursor:
    if value.file_name is None and value.dev is None and value.ino is None:
        return TranscriptCursor(
            value.conversation_id,
            last_step=value.last_step,
            consumed=value.consumed,
            digest=value.digest,
            last_row_digest=value.last_row_digest,
            size=value.consumed if value.file_name is not None else 0,
            complete=True,
        )
    digest = value.digest
    return TranscriptCursor(
        value.conversation_id,
        file_name=value.file_name,
        dev=value.dev,
        ino=value.ino,
        consumed=value.consumed,
        digest=digest,
        last_step=value.last_step,
        last_row_digest=value.last_row_digest,
        size=value.consumed,
        complete=True,
        file_digest=digest,
    )


def _baseline_evidence(evidence: EvidenceState, row: dict, resolved: dict | None = None) -> None:
    evidence.apply_row(row, resolved=resolved)
    if (evidence.history_changed or evidence.background_unknown
            or evidence.result_incomplete or evidence.input_unverified
            or evidence.notice_limit):
        raise TranscriptError("activity_unknown", "会话记录无法核实。")


class TranscriptReader:
    def __init__(self, cid: str, *, root: Path | None = None):
        try:
            self.cid = conversation_id(cid)
        except ValueError:
            raise TranscriptError("activity_unknown", "会话标识无效。") from None
        self.root = Path.home() if root is None else root
        self.logs = (self.root / ".gemini" / "antigravity" / "brain" / self.cid
                     / ".system_generated" / "logs")
        self.main_path = self.logs / "transcript.jsonl"
        self.full_path = self.logs / "transcript_full.jsonl"
        self.fulltext = FullTextReader(self.root, self.full_path)
        self._messages: dict[str, tuple[tuple, str | None]] = {}

    def background_cancellations(self, pending: set[str]) -> frozenset[str]:
        """只缓存文件身份和匹配的任务 ID。缺失、半写或超限均不解除占位。"""
        if not pending:
            return frozenset()
        directory = self.logs.parent / "messages"
        fd = files.open_relative(directory, self.root, directory=True)
        if fd is None:
            return frozenset()
        current = {}
        canceled = set()
        try:
            with os.scandir(fd) as entries:
                for index, entry in enumerate(entries):
                    if index >= limits.MAX_MESSAGE_FILES:
                        return frozenset()
                    match = MESSAGE_NAME.fullmatch(entry.name)
                    if not match:
                        continue
                    info = entry.stat(follow_symlinks=False)
                    if (not stat.S_ISREG(info.st_mode) or not files.owner_ok(info)
                            or not 0 < info.st_size <= limits.MAX_MESSAGE_BYTES):
                        continue
                    key = (info.st_dev, info.st_ino, info.st_size,
                           info.st_mtime_ns, info.st_ctime_ns)
                    previous, task = self._messages.get(entry.name, (None, None))
                    if key != previous:
                        raw = files.read_file(directory / entry.name, self.root,
                                              limits.MAX_MESSAGE_BYTES)
                        if raw is None or len(raw) != info.st_size:
                            continue
                        try:
                            message = ipc.parse_json_object(raw)
                        except ipc.IpcError:
                            continue
                        task = canceled_task_id(message, self.cid, match[1])
                    current[entry.name] = (key, task)
                    if task in pending:
                        canceled.add(task)
        except OSError:
            return frozenset()
        finally:
            os.close(fd)
        self._messages = current
        return frozenset(canceled)

    def probe_identity(self) -> tuple[int, int, int, int] | None:
        """返回主记录当前文件身份快照；不可访问或异常时返回 None。"""
        fd = files.open_relative(self.main_path, self.root, directory=False)
        if fd is None:
            return None
        try:
            info = os.fstat(fd)
            return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
        except OSError:
            return None
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def _read_fd(self, fd: int, code: str, *, overflow_code: str | None = None) -> bytes:
        try:
            data = bytearray()
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                data.extend(chunk)
                if len(data) > limits.MAX_TRANSCRIPT_BYTES:
                    raise TranscriptError(overflow_code or code, "会话记录超过限制。")
            return bytes(data)
        except TranscriptError:
            raise
        except OSError:
            raise TranscriptError(code, "会话记录不可读。") from None

    def _read_bounded(self, path: Path, code: str, *,
                      overflow_code: str | None = None) -> tuple[bytes, os.stat_result]:
        fd = files.open_relative(path, self.root, directory=False)
        if fd is None:
            raise TranscriptError(code, "会话记录缺失或不可读。")
        try:
            before = os.fstat(fd)
            data = self._read_fd(fd, code, overflow_code=overflow_code)
            after = os.fstat(fd)
            before_key = (before.st_dev, before.st_ino, before.st_size,
                          before.st_mtime_ns)
            after_key = (after.st_dev, after.st_ino, after.st_size,
                         after.st_mtime_ns)
            if before_key != after_key or len(data) != after.st_size:
                raise TranscriptError(code, "会话记录在读取期间发生变化。")
            return data, after
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    @staticmethod
    def _parse_rows(lines: list[bytes], last_seen: int,
                    last_digest: str | None,
                    code: str) -> tuple[list[dict], int, str | None]:
        rows: list[dict] = []
        for line in lines:
            if not line or len(line) > limits.MAX_TRANSCRIPT_LINE_BYTES:
                raise TranscriptError(code, "会话记录行无效。")
            try:
                row = ipc.parse_json_object(line)
            except ipc.IpcError:
                raise TranscriptError(code, "会话记录无法解析。") from None
            if not isinstance(row, dict):
                raise TranscriptError(code, "会话记录格式无效。")
            idx = row.get("step_index")
            if type(idx) is not int or idx < 0:
                raise TranscriptError(code, "会话记录步骤号无效。")
            try:
                digest = canonical_row_digest(row)
            except (TypeError, ValueError, RecursionError):
                raise TranscriptError(code, "会话记录无法规范化。") from None
            if idx == last_seen and last_seen >= 0:
                if last_digest is not None and digest == last_digest:
                    continue
                raise TranscriptError(code, "会话记录同号冲突。")
            if idx != last_seen + 1:
                raise TranscriptError(code, "会话记录步骤不连续。")
            rows.append(row)
            last_seen = idx
            last_digest = digest
        return rows, last_seen, last_digest

    def refresh(self, cursor: TranscriptCursor | Baseline | None = None) -> RefreshResult:
        if cursor is None:
            current = TranscriptCursor(self.cid)
        elif isinstance(cursor, Baseline):
            if cursor.conversation_id != self.cid:
                raise TranscriptError("history_changed", "基线不属于当前会话。")
            current = cursor_from_baseline(cursor)
        elif isinstance(cursor, TranscriptCursor):
            if cursor.conversation_id != self.cid:
                raise TranscriptError("history_changed", "游标不属于当前会话。")
            current = cursor
        else:
            raise TranscriptError("history_changed", "游标无效。")

        fd = files.open_relative(self.main_path, self.root, directory=False)
        if fd is None:
            return RefreshResult([], False, current, missing=True)
        try:
            info = os.fstat(fd)
            if current.file_name is not None:
                if (info.st_dev, info.st_ino) != (current.dev, current.ino):
                    raise TranscriptError("history_changed", "会话记录已替换。")
            if (current.file_name is not None and info.st_size == current.size
                    and info.st_mtime_ns == current.mtime_ns):
                return RefreshResult([], current.complete, current, missing=False)
            data = self._read_fd(fd, "history_changed",
                                 overflow_code="resource_limit")
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

        if len(data) < current.consumed:
            raise TranscriptError("history_changed", "会话记录已缩短。")
        if current.file_name is not None or current.consumed:
            if hashlib.sha256(data[:current.consumed]).hexdigest() != current.digest:
                raise TranscriptError("history_changed", "会话记录历史已变化。")
        remaining = data[current.consumed:]
        if not remaining:
            complete = current.complete
            complete_bytes = b""
        else:
            last_lf = remaining.rfind(b"\n")
            if last_lf < 0:
                complete = False
                complete_bytes = b""
            else:
                complete = last_lf == len(remaining) - 1
                complete_bytes = remaining[:last_lf + 1]

        rows: list[dict] = []
        last_seen = current.last_step
        last_digest = current.last_row_digest
        if complete_bytes:
            rows, last_seen, last_digest = self._parse_rows(
                complete_bytes[:-1].split(b"\n"), last_seen, last_digest,
                "history_changed")

        new_consumed = current.consumed + len(complete_bytes)
        new_digest = hashlib.sha256(data[:new_consumed]).hexdigest()
        new_cursor = TranscriptCursor(
            conversation_id=self.cid,
            file_name=self.main_path.name,
            dev=info.st_dev,
            ino=info.st_ino,
            consumed=new_consumed,
            digest=new_digest,
            last_step=last_seen,
            last_row_digest=last_digest,
            size=len(data),
            mtime_ns=info.st_mtime_ns,
            complete=complete,
            file_digest=hashlib.sha256(data).hexdigest(),
        )
        return RefreshResult(rows, complete, new_cursor, missing=False)

    def verify_cursor(self, cursor: TranscriptCursor) -> bool:
        if not isinstance(cursor, TranscriptCursor) or cursor.file_name is None:
            return False
        fd = files.open_relative(self.main_path, self.root, directory=False)
        if fd is None:
            return False
        try:
            info = os.fstat(fd)
        except OSError:
            return False
        finally:
            try:
                os.close(fd)
            except OSError:
                pass
        if (info.st_dev, info.st_ino) != (cursor.dev, cursor.ino):
            return False
        return (info.st_size == cursor.size
                and info.st_mtime_ns == cursor.mtime_ns)

    def verify_full_witness(self, witness: FileWitness | None) -> bool:
        return self.fulltext.verify_full_witness(witness)

    def verify_full_prefixes(self, witnesses,
                             trusted: dict[int, str] | None = None) -> bool:
        return self.fulltext.verify_full_prefixes(witnesses, trusted)

    def read_full_many(self, requests: list[tuple[int, dict | None]]) -> list[dict]:
        return self.fulltext.read_full_many(requests)

    def read_full(self, step_index: int, main_row: dict | None = None) -> dict:
        if type(step_index) is not int or step_index < 0:
            raise TranscriptError("result_incomplete", "步骤号无效。")
        return self.read_full_many([(step_index, main_row)])[0]

    def _snapshot_full_witness(self) -> FileWitness | None:
        try:
            raw, info = self._read_bounded(self.full_path, "result_incomplete",
                                           overflow_code="resource_limit")
        except TranscriptError:
            return None
        return FileWitness(
            file_name=self.full_path.name,
            dev=info.st_dev,
            ino=info.st_ino,
            size=info.st_size,
            mtime_ns=info.st_mtime_ns,
            digest=hashlib.sha256(raw).hexdigest(),
        )

    def _apply_baseline_rows(self, evidence: EvidenceState, rows: list[dict]) -> None:
        if not any(needs_full_row(row) for row in rows):
            for row in rows:
                _baseline_evidence(evidence, row)
            return
        try:
            with self.fulltext.batch() as lookup:
                for row in rows:
                    full = lookup(row["step_index"], row) if needs_full_row(row) else None
                    _baseline_evidence(evidence, row, full)
        except TranscriptError as exc:
            raise TranscriptError("activity_unknown", exc.message) from None

    def _verify_witness_set(self, witnesses: tuple[FileWitness, ...],
                            message: str) -> None:
        seen: set[tuple] = set()
        for witness in witnesses:
            core = (witness.file_name, witness.dev, witness.ino, witness.size,
                    witness.mtime_ns, witness.digest)
            if core in seen:
                continue
            seen.add(core)
            if not self.verify_full_witness(witness):
                raise TranscriptError("activity_unknown", message)

    @staticmethod
    def _complete_reply(rows: list[dict], evidence: EvidenceState) -> bool:
        last_row = rows[-1]
        return (last_row.get("type") == "PLANNER_RESPONSE"
                and last_row.get("source") == "MODEL"
                and last_row.get("status") == "DONE"
                and not last_row.get("tool_calls")
                and evidence.reply_step == evidence.last_step
                and evidence.input_step is not None)

    def _baseline_from_rows(self, cursor: TranscriptCursor, evidence: EvidenceState,
                            full_witnesses: tuple[FileWitness, ...]) -> Baseline:
        canceled = self.background_cancellations(evidence.pending)
        return Baseline(
            conversation_id=self.cid,
            last_step=evidence.last_step,
            file_name=cursor.file_name,
            dev=cursor.dev,
            ino=cursor.ino,
            consumed=cursor.consumed,
            digest=cursor.digest,
            pending=frozenset(evidence.pending - canceled),
            canceled_background=canceled,
            input_step=evidence.input_step,
            reply_step=evidence.reply_step,
            reply_model=evidence.reply_model,
            last_row_digest=cursor.last_row_digest,
            full_witnesses=full_witnesses,
        )

    def _baseline_from_clear(self, witness: ClearWitness) -> Baseline:
        if (not isinstance(witness, ClearWitness)
                or witness.conversation_id != self.cid
                or not isinstance(witness.cursor, TranscriptCursor)
                or witness.cursor.conversation_id != self.cid):
            raise TranscriptError("activity_unknown", "旧会话边界证明无效。")
        self.fulltext.reset_full_witnesses()
        if not self.verify_full_prefixes(witness.full_witnesses):
            raise TranscriptError("activity_unknown", "旧全文证明已变化。")
        try:
            result = self.refresh(witness.cursor)
        except TranscriptError as exc:
            raise TranscriptError("activity_unknown", exc.message) from None
        if result.missing or not result.complete:
            raise TranscriptError("activity_unknown", "会话记录不完整。")
        cursor = result.cursor
        if not isinstance(cursor, TranscriptCursor) or cursor.file_name is None:
            raise TranscriptError("activity_unknown", "会话记录边界无效。")
        rows = list(result.rows)
        evidence = EvidenceState(
            self.cid, last_step=witness.cursor.last_step)
        full_witnesses: tuple[FileWitness, ...] = ()
        if rows:
            self._apply_baseline_rows(evidence, rows)
            if (not self._complete_reply(rows, evidence)
                    or evidence.input_step <= witness.cursor.last_step):
                raise TranscriptError("activity_unknown", "边界后末轮不是完整的普通回复。")
            full_witnesses = self.fulltext.full_witnesses()
        if witness.full_witnesses and not full_witnesses:
            current = self._snapshot_full_witness()
            if current is None:
                raise TranscriptError("activity_unknown", "完整记录不可用。")
            full_witnesses = (current,)
        baseline = self._baseline_from_rows(cursor, evidence, full_witnesses)
        if not self.verify_cursor(cursor):
            raise TranscriptError("activity_unknown", "会话记录已发生变化。")
        self._verify_witness_set(baseline.full_witnesses, "完整记录已发生变化。")
        return baseline

    def baseline(self, clear_witness: ClearWitness | None = None) -> Baseline:
        if clear_witness is not None:
            return self._baseline_from_clear(clear_witness)
        self.fulltext.reset_full_witnesses()
        raw, info = self._read_bounded(self.main_path, "activity_unknown")
        if not raw or not raw.endswith(b"\n"):
            raise TranscriptError("activity_unknown", "会话记录末尾不完整。")
        rows, _last_seen, last_digest = self._parse_rows(
            raw[:-1].split(b"\n"), -1, None, "activity_unknown")
        evidence = EvidenceState(self.cid)
        self._apply_baseline_rows(evidence, rows)
        full_witnesses = self.fulltext.full_witnesses()
        self._verify_witness_set(full_witnesses, "完整记录在读取期间发生变化。")
        if evidence.last_step < 0:
            raise TranscriptError("activity_unknown", "会话记录为空。")
        if not self._complete_reply(rows, evidence):
            raise TranscriptError("activity_unknown", "末轮不是完整的普通回复。")
        cursor = TranscriptCursor(
            conversation_id=self.cid,
            file_name=self.main_path.name,
            dev=info.st_dev,
            ino=info.st_ino,
            consumed=len(raw),
            digest=hashlib.sha256(raw).hexdigest(),
            last_step=evidence.last_step,
            last_row_digest=last_digest,
        )
        return self._baseline_from_rows(cursor, evidence, full_witnesses)

    def verify_unchanged(self, baseline: Baseline) -> None:
        if baseline.file_name is None:
            return
        raw, info = self._read_bounded(self.main_path, "activity_unknown")
        if ((info.st_dev, info.st_ino) != (baseline.dev, baseline.ino)
                or len(raw) != baseline.consumed
                or hashlib.sha256(raw).hexdigest() != baseline.digest):
            raise TranscriptError("activity_unknown", "会话记录已发生变化。")
        self._verify_witness_set(baseline.full_witnesses, "完整记录已发生变化。")
        canceled = baseline.canceled_background
        if canceled and self.background_cancellations(set(canceled)) != canceled:
            raise TranscriptError("activity_unknown", "后台取消通知已发生变化。")


def baseline(cid: str, *, root: Path | None = None) -> Baseline:
    return TranscriptReader(cid, root=root).baseline()
