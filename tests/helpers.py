"""离线测试夹具：隔离 HOME、模拟 HTTP/Unix 服务与子进程入口。"""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import queue
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
PLUGIN = ROOT / "plugin"
BIN = ROOT / "bin" / "agy-bridge"

if str(PLUGIN) not in sys.path:
    sys.path.insert(0, str(PLUGIN))

import ipc  # noqa: E402


def make_env(home: Path, extra: dict | None = None) -> dict[str, str]:
    python_dir = str(Path(sys.executable).resolve().parent)
    env = {
        "HOME": str(home),
        "PATH": f"{python_dir}:/usr/bin:/bin",
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    if extra:
        env.update({str(key): str(value) for key, value in extra.items()})
    return env


@contextmanager
def isolated_env(home: Path, extra: dict | None = None):
    saved = os.environ.copy()
    os.environ.clear()
    os.environ.update(make_env(home, extra))
    try:
        yield
    finally:
        os.environ.clear()
        os.environ.update(saved)


def runtime_paths_for(home: Path) -> ipc.RuntimePaths:
    root = home / ".agy-bridge"
    return ipc.RuntimePaths(root, root / "control.sock", root / "stop.sock")


def ensure_runtime_dir(home: Path) -> Path:
    root = home / ".agy-bridge"
    root.mkdir(mode=0o700, exist_ok=True)
    os.chmod(root, 0o700)
    return root


def write_project_config(home: Path, filename: str, config) -> None:
    config_dir = home / ".gemini" / "config" / "projects"
    config_dir.mkdir(parents=True, exist_ok=True)
    content = config if isinstance(config, str) else json.dumps(config, ensure_ascii=False)
    (config_dir / filename).write_text(content, encoding="utf-8")


def write_transcript(home: Path, cid: str, rows: list[dict],
                     full_rows: list[dict] | None = None) -> Path:
    logs = home / ".gemini" / "antigravity" / "brain" / cid / ".system_generated" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in rows]
    (logs / "transcript.jsonl").write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    full = rows if full_rows is None else full_rows
    full_lines = [json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in full]
    (logs / "transcript_full.jsonl").write_text(
        "\n".join(full_lines) + ("\n" if full_lines else ""), encoding="utf-8")
    return logs


def simple_history(cid: str = "c1", reply: str = "上一轮回复") -> list[dict]:
    return [
        {"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT",
         "status": "DONE", "content": "<USER_REQUEST>\n上一轮输入\n</USER_REQUEST>"},
        {"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE",
         "status": "DONE", "model": "gemini-4-neon-high", "content": reply},
    ]


def write_agentapi_script(home: Path, record_path: Path, *, mode: str = "wrapper",
                          response: str = '{"response":{"sendMessage":{}}}',
                          stderr: str = "", exit_code: int = 0,
                          sleep: float = 0.0, append: bool = False) -> Path:
    if mode == "wrapper":
        path = home / ".gemini" / "antigravity" / "bin" / "agentapi"
    else:
        path = home / "bin" / "fake-host"
    path.parent.mkdir(parents=True, exist_ok=True)
    if append:
        record_line = (
            "with open(" + repr(str(record_path)) + ",'a',encoding='utf-8') as _log:\n"
            "    _log.write(json.dumps(sys.argv[1:],ensure_ascii=False)+'\\n')\n"
        )
    else:
        record_line = (
            "open(" + repr(str(record_path)) + ",'w',encoding='utf-8').write("
            "json.dumps(sys.argv[1:],ensure_ascii=False))\n"
        )
    script = (
        f"#!{sys.executable}\n"
        "import json,sys,time\n"
        + record_line +
        f"time.sleep({sleep!r})\n"
        f"sys.stdout.write({response!r})\n"
        f"sys.stderr.write({stderr!r})\n"
        f"raise SystemExit({int(exit_code)})\n"
    )
    path.write_text(script, encoding="utf-8")
    path.chmod(0o755)
    return path


def read_recorded_args(record_path: Path) -> list[str]:
    return json.loads(record_path.read_text(encoding="utf-8"))


def read_recorded_args_log(record_path: Path) -> list[list[str]]:
    """读取 append=True 替身逐次追加的调用日志；未调用时返回空列表。"""
    if not record_path.exists():
        return []
    rows = []
    for line in record_path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return rows


def read_json_lines(record_path: Path) -> list[dict]:
    if not record_path.exists():
        return []
    return [json.loads(line) for line in record_path.read_text(encoding="utf-8").splitlines()
            if line.strip()]


def write_capabilities(home: Path, project_id: str = "p1", cid: str = "c1") -> None:
    config_dir = home / ".gemini" / "config" / "projects"
    config_dir.mkdir(parents=True, exist_ok=True)
    (config_dir / "bridge-test.json").write_text(
        json.dumps({"id": project_id}, ensure_ascii=False), encoding="utf-8"
    )
    logs = home / ".gemini" / "antigravity" / "brain" / cid / ".system_generated" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    (logs / "transcript.jsonl").write_text('{"step_index":0}\n', encoding="utf-8")
    (logs / "transcript_full.jsonl").write_text('{"step_index":0}\n', encoding="utf-8")


def run_cli(home: Path, args: list[str], *, stdin: bytes = b"",
            cwd: Path | None = None, extra_env: dict | None = None,
            timeout: float = 10.0) -> subprocess.CompletedProcess:
    if cwd is None:
        cwd = home
    return subprocess.run(
        [str(BIN), *args],
        cwd=str(cwd),
        env=make_env(home, extra_env),
        input=stdin,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )


def single_json(stdout: bytes) -> dict:
    text = stdout.decode("utf-8")
    if not text.endswith("\n") or len(text.splitlines()) != 1:
        raise AssertionError(f"stdout 不是单个 JSON 行: {text!r}")
    value = json.loads(text)
    if not isinstance(value, dict):
        raise AssertionError(f"stdout JSON 不是对象: {value!r}")
    return value


class MockUpstream:
    """本地模拟 ConversationService HTTP 服务，记录每个请求。"""

    def __init__(self, responder=None):
        self.requests: list[dict] = []
        self.lock = threading.Lock()
        self.responder = responder or (
            lambda method, path, headers, body: (404, {}, b'{"error":"not found"}')
        )
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, fmt, *args):
                pass

            def _handle(self):
                length = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(length) if length > 0 else b""
                headers = {key.lower(): value for key, value in self.headers.items()}
                with outer.lock:
                    outer.requests.append({
                        "method": self.command,
                        "path": self.path,
                        "headers": headers,
                        "body": body,
                    })
                    responder = outer.responder
                status, extra_headers, payload = responder(
                    self.command, self.path, headers, body
                )
                try:
                    self.send_response(status)
                    for key, value in extra_headers.items():
                        self.send_header(key, value)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    if payload:
                        self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_POST(self):
                self._handle()

            def do_GET(self):
                self._handle()

        class Server(ThreadingHTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.server = Server(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.address = f"127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.stop()


class MockControlServer:
    """临时 HOME 下的受控控制套接字，用于测试 CLI 协议与错误分支。"""

    def __init__(self, home: Path, responder=None, *, handshake=None,
                 raw_response=None, close_after_handshake: bool = False,
                 close_without_handshake: bool = False,
                 drop_response: bool = False):
        self.home = home
        self.paths = runtime_paths_for(home)
        ensure_runtime_dir(home)
        self.responder = responder
        self.handshake = handshake if handshake is not None else {
            "version": 1, "instance_id": "a" * 32,
        }
        self.raw_response = raw_response
        self.close_after_handshake = close_after_handshake
        self.close_without_handshake = close_without_handshake
        self.drop_response = drop_response
        self.requests: list[dict] = []
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.bind(str(self.paths.control))
        os.chmod(self.paths.control, 0o600)
        self._sock.listen(8)
        self._sock.settimeout(0.05)
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def start(self):
        self._thread.start()
        return self

    def _loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                self._handle(conn)
            finally:
                try:
                    conn.close()
                except OSError:
                    pass

    def _handle(self, conn: socket.socket):
        try:
            conn.settimeout(2.0)
            if self.close_without_handshake:
                return
            if isinstance(self.handshake, bytes):
                conn.sendall(self.handshake)
            else:
                conn.sendall(ipc.encode_frame(self.handshake, ipc.CONTROL_LIMIT))
            if self.close_after_handshake:
                return
            try:
                request = ipc.recv_frame(conn, ipc.CONTROL_LIMIT)
            except ipc.IpcError:
                return
            self.requests.append(request)
            if self.drop_response:
                return
            if self.raw_response is not None:
                response = self.raw_response
            elif self.responder is not None:
                response = self.responder(request)
            else:
                response = {"version": 1, "ok": True, "data": {}}
            if response is None:
                return
            if isinstance(response, bytes):
                conn.sendall(response)
            else:
                conn.sendall(ipc.encode_frame(response, ipc.CONTROL_LIMIT))
        except (OSError, ipc.IpcError):
            pass

    def stop(self):
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=2)
        try:
            self.paths.control.unlink(missing_ok=True)
        except OSError:
            pass

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.stop()


class StopCollector:
    """临时 HOME 下接收 Stop 通知的监听端。"""

    def __init__(self, home: Path):
        self.home = home
        self.paths = runtime_paths_for(home)
        ensure_runtime_dir(home)
        self._frames: queue.Queue = queue.Queue()
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.bind(str(self.paths.stop))
        os.chmod(self.paths.stop, 0o600)
        self._sock.listen(8)
        self._sock.settimeout(0.05)
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def start(self):
        self._thread.start()
        return self

    def _loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                conn.settimeout(0.5)
                frame = ipc.recv_frame(conn, ipc.STOP_LIMIT)
                self._frames.put(frame)
            except ipc.IpcError:
                pass
            finally:
                try:
                    conn.close()
                except OSError:
                    pass

    def get(self, timeout: float = 0.5) -> dict:
        return self._frames.get(timeout=timeout)

    def empty(self, timeout: float = 0.15) -> bool:
        try:
            item = self._frames.get(timeout=timeout)
        except queue.Empty:
            return True
        self._frames.put(item)
        return False

    def stop(self):
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=2)
        try:
            self.paths.stop.unlink(missing_ok=True)
        except OSError:
            pass

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.stop()


def hook_command() -> tuple[list[str], Path]:
    manifest = json.loads((PLUGIN / "hooks.json").read_text(encoding="utf-8"))
    command = manifest["antigravity-bridge"]["Stop"][0]["command"]
    return shlex.split(command), PLUGIN


def run_hook(home: Path, payload: bytes, *, timeout: float = 4.0) -> subprocess.CompletedProcess:
    command, cwd = hook_command()
    return subprocess.run(
        command,
        cwd=str(cwd),
        env=make_env(home),
        input=payload,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )


def start_sidecar(home: Path, extra_env: dict | None = None) -> subprocess.Popen:
    manifest = json.loads(
        (PLUGIN / "sidecars" / "bridge" / "sidecar.json").read_text(encoding="utf-8")
    )
    cwd = PLUGIN / "sidecars" / "bridge"
    argv = [manifest["command"], *manifest["args"]]
    return subprocess.Popen(
        argv,
        cwd=str(cwd),
        env=make_env(home, extra_env),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def wait_sidecar_ready(home: Path, proc: subprocess.Popen, timeout: float = 6.0) -> dict:
    paths = runtime_paths_for(home)
    deadline = time.monotonic() + timeout
    last_exc: Exception | None = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise AssertionError(f"sidecar 提前退出 rc={proc.returncode} stderr={err!r}")
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.settimeout(0.2)
                client.connect(str(paths.control))
                return ipc.recv_frame(client, ipc.CONTROL_LIMIT)
        except (OSError, ipc.IpcError) as exc:
            last_exc = exc
            time.sleep(0.02)
    raise AssertionError(f"sidecar 未就绪: {last_exc!r}")


def stop_process(proc: subprocess.Popen, sig: int = signal.SIGTERM,
                 timeout: float = 5.0) -> tuple[int, bytes, bytes]:
    if proc.poll() is None:
        proc.send_signal(sig)
    try:
        out, err = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        out, err = proc.communicate()
    return proc.returncode, out, err


DEFAULT_MODEL = "gemini-4-neon-high"


def make_user_input(step: int, text: str) -> dict:
    return {"step_index": step, "source": "USER_EXPLICIT", "type": "USER_INPUT",
            "status": "DONE", "content": f"<USER_REQUEST>\n{text}\n</USER_REQUEST>"}


def make_reply(step: int, text: str, model: str = DEFAULT_MODEL) -> dict:
    return {"step_index": step, "source": "MODEL", "type": "PLANNER_RESPONSE",
            "status": "DONE", "model": model, "content": text}


def make_tool_planner(step: int, model: str = DEFAULT_MODEL) -> dict:
    return {"step_index": step, "source": "MODEL", "type": "PLANNER_RESPONSE",
            "status": "DONE", "model": model, "tool_calls": [{"name": "run_command"}]}


def make_foreground_done(step: int, content: str = "前台步骤完成") -> dict:
    return {"step_index": step, "source": "MODEL", "type": "GENERIC",
            "status": "DONE", "content": content}


def make_canceled_tool(step: int, content: str = "取消的工具") -> dict:
    return {"step_index": step, "source": "MODEL", "type": "GENERIC",
            "status": "CANCELED", "content": content}


def make_background_start(cid: str, step: int, description: str = "test") -> dict:
    task_id = f"{cid}/task-{step}"
    return {"step_index": step, "source": "MODEL", "type": "GENERIC",
            "status": "RUNNING",
            "content": f"Tool is running as a background task with task id: {task_id}\n"
                       f"Task Description: {description}"}


def make_background_reminder(step: int, cid: str, bg_step: int,
                             detail: str = "test") -> dict:
    task_id = f"{cid}/task-{bg_step}"
    return {"step_index": step, "source": "SYSTEM", "type": "SYSTEM_MESSAGE",
            "status": "DONE",
            "content": "<SYSTEM_MESSAGE>\n"
                       f"[Message] timestamp=2026-01-01T00:00:01Z sender={task_id} "
                       "priority=MESSAGE_PRIORITY_HIGH content=Background command is "
                       f"still running after 120s: {detail}\n</SYSTEM_MESSAGE>"}


def make_background_finish(step: int, cid: str, bg_step: int,
                           result: str = "Command exited with code 0.") -> dict:
    task_id = f"{cid}/task-{bg_step}"
    return {"step_index": step, "source": "SYSTEM", "type": "SYSTEM_MESSAGE",
            "status": "DONE",
            "content": "<SYSTEM_MESSAGE>\n"
                       f'[Message] timestamp=2026-01-02T00:00:01Z sender={task_id} '
                       f'priority=MESSAGE_PRIORITY_HIGH content=Task id "{task_id}" '
                       f"finished with result:\n{result}\n</SYSTEM_MESSAGE>"}


def sample_background_rows(cid: str = "c1", prompt: str = "运行测试") -> list[dict]:
    return [
        {"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT",
         "status": "DONE",
         "content": f"<USER_REQUEST>\n{prompt}\n</USER_REQUEST>\n"
                    "<ADDITIONAL_METADATA>\nexample\n</ADDITIONAL_METADATA>"},
        make_tool_planner(1),
        make_background_start(cid, 2),
        make_reply(3, "测试运行中"),
        make_background_reminder(4, cid, 2),
        make_background_finish(5, cid, 2),
        make_reply(6, "3 项测试通过"),
    ]


def truncated_content(text: str, k: int = 12) -> str:
    if len(text) <= 2 * k + 1:
        raise ValueError("full text must exceed 2*k+1")
    return text[:k] + "…" + text[-k:]


def make_truncated_row(row: dict, k: int = 12, *, model: str | None = None) -> dict:
    result = dict(row)
    result["content"] = truncated_content(row["content"], k)
    result["truncated_fields"] = ["content"]
    if model is not None:
        result["model"] = model
    return result


def transcript_logs(home: Path, cid: str) -> tuple[Path, Path]:
    logs = home / ".gemini" / "antigravity" / "brain" / cid / ".system_generated" / "logs"
    return logs / "transcript.jsonl", logs / "transcript_full.jsonl"


def _write_jsonl(path: Path, rows: list[dict], *, append: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    mode = "a" if append else "w"
    with open(path, mode, encoding="utf-8") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def write_transcript_parts(home: Path, cid: str, main_rows: list[dict],
                           full_rows: list[dict]) -> None:
    main, full = transcript_logs(home, cid)
    _write_jsonl(main, main_rows)
    _write_jsonl(full, full_rows)


def append_main_rows(home: Path, cid: str, rows: list[dict]) -> None:
    main, _ = transcript_logs(home, cid)
    _write_jsonl(main, rows, append=True)


def append_full_rows(home: Path, cid: str, rows: list[dict]) -> None:
    _, full = transcript_logs(home, cid)
    _write_jsonl(full, rows, append=True)


def append_rows(home: Path, cid: str, rows: list[dict], *,
                full_rows: list[dict] | None = None) -> None:
    """先追加主记录；full_rows=None 复用主记录，显式空列表表示暂无全文。"""
    append_main_rows(home, cid, rows)
    append_full_rows(home, cid, rows if full_rows is None else full_rows)


def fast_observation():
    """缩短使用真实时钟的集成测试，保留两套退避各自的检查次数。"""
    import limits
    return mock.patch.multiple(limits, POLL_BACKOFF=(0.01,) * len(limits.POLL_BACKOFF),
                               VERIFY_BACKOFF=(0.01,) * len(limits.VERIFY_BACKOFF))


class ControlledClock:
    def __init__(self, start: float = 1000.0):
        self.value = float(start)
        self._listeners: set = set()
        self.subscribe_calls = 0

    def __call__(self) -> float:
        return self.value

    def now(self) -> float:
        return self.value

    def subscribe(self, callback):
        self.subscribe_calls += 1
        self._listeners.add(callback)
        return callback

    def listener_count(self) -> int:
        return len(self._listeners)

    def unsubscribe(self, token) -> None:
        self._listeners.discard(token)

    def _notify(self) -> None:
        for callback in list(self._listeners):
            try:
                callback()
            except Exception:
                pass

    def set_at_least(self, value: float) -> None:
        if value > self.value:
            self.value = float(value)
            self._notify()

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("seconds must be non-negative")
        self.value += seconds
        self._notify()


class ReplayHarness:
    """可独立推进主/全文记录、会话状态、写回执与 Stop 的隔离回放夹具。"""

    def __init__(self, home: Path, *, cid: str = "c1", project_id: str = "p1",
                 environment_id: str = "w1", run_state: str = "RUN_STATE_IDLE",
                 agentapi_response: str = '{"response":{"sendMessage":{}}}',
                 initial_rows: list[dict] | None = None,
                 initial_full: list[dict] | None = None,
                 clock: ControlledClock | None = None, limits=None,
                 activity_source_factory=None):
        import sidecar
        from storage import transcript
        from upstream import conversations

        self.home = Path(home)
        self.cid = cid
        self.project_id = project_id
        self.environment_id = environment_id
        self.run_state = run_state
        self.clock = ControlledClock() if clock is None else clock
        self.loop = asyncio.get_running_loop()
        write_project_config(
            self.home, f"{project_id}.json",
            {"id": project_id, "name": "项目",
             "environments": {"environments": [
                 {"id": environment_id, "name": environment_id}]}})
        if initial_rows is not None:
            write_transcript(self.home, cid, initial_rows, full_rows=initial_full)
        self.agentapi_log = self.home / "agentapi-calls.jsonl"
        write_agentapi_script(self.home, self.agentapi_log, mode="wrapper",
                              response=agentapi_response, append=True)
        self.create_log = self.home / "create-calls.jsonl"
        self.get_calls: list[str] = []
        self.create_calls: list[dict] = []
        self.commits: list[dict] = []
        self.read_full_steps: list[int] = []
        self.obs_refresh_started = 0
        self.obs_refresh_completed = 0
        self.wait_seq = 0
        self.wait_records: list[dict] = []
        self.obs_waiting = False
        self.current_obs = None
        self.observations: list = []
        self.observer_tasks: list[asyncio.Task] = []
        self._stop_ns = 0
        self._rid = 0
        self._activity_source_factory = activity_source_factory
        self._closed = False
        self._change_event = asyncio.Event()
        owner = self

        class ProbeReader(transcript.TranscriptReader):
            def refresh(self, cursor=None):
                owner.obs_refresh_started += 1
                try:
                    return super().refresh(cursor)
                finally:
                    owner.obs_refresh_completed += 1
                    owner._notify()

            def read_full(self, step_index, main_row=None):
                owner.read_full_steps.append(step_index)
                owner._notify()
                return super().read_full(step_index, main_row)

        self._probe_reader_class = ProbeReader
        self.app = sidecar.Sidecar(
            instance_id="a" * 32,
            get_conversation=self._get,
            create_conversation=self._create,
            transcript_reader=self._reader_factory,
            clock=self.clock,
            limits=limits,
            observer_factory=self._observer_factory)
        self._wrap_manager()

    def _reader_factory(self, cid: str):
        return self._probe_reader_class(cid, root=self.home)

    async def _get(self, cid: str):
        from upstream import conversations
        self.get_calls.append(cid)
        self._notify()
        return conversations.Conversation(
            cid, self.project_id, self.environment_id, self.run_state, ())

    async def _create(self, project_id: str, prompt: str, *, environment_id,
                      title, model):
        from upstream import conversations
        entry = {
            "call": len(self.create_calls) + 1,
            "project_id": project_id,
            "environment_id": environment_id,
            "title": title,
            "model": model,
            "prompt": prompt,
        }
        with open(self.create_log, "a", encoding="utf-8") as stream:
            stream.write(json.dumps(entry, ensure_ascii=False) + "\n")
        self.create_calls.append(entry)
        self._notify()
        return conversations.WriteReceipt(
            "created", self.cid, None, True,
            conversations.Conversation(
                self.cid, self.project_id, self.environment_id,
                self.run_state, ()))

    def _observer_factory(self, record, slot, inbox):
        from observation import observer
        try:
            reader = self.app._reader_factory(record.conversation_id)
        except Exception:
            return None
        source = (inbox if self._activity_source_factory is None
                  else self._activity_source_factory(record, slot, inbox))
        obs = observer.Observation(
            self.app.manager, record, slot, source, reader, self.app._get,
            read_semaphore=self.app._read_semaphore)
        self.observations.append(obs)
        self.current_obs = obs

        async def instrumented_wait(deadline):
            self.obs_waiting = True
            self.wait_seq += 1
            self.wait_records.append({
                "seq": self.wait_seq,
                "refresh_started": self.obs_refresh_started,
                "retries": obs.schedule.retries_done,
                "deadline": deadline,
            })
            self._notify()
            try:
                return await original_wait(deadline)
            finally:
                self.obs_waiting = False
                self._notify()

        original_wait = obs._wait_change
        obs._wait_change = instrumented_wait
        task = asyncio.create_task(obs.run(), name=f"replay-observe-{record.conversation_id}")
        self.observer_tasks.append(task)
        task.add_done_callback(lambda _task: self._notify())
        return task

    def _wrap_manager(self):
        from runtime import tasks
        manager = self.app.manager
        original_commit = manager.commit_observation
        original_release = manager.release_slot

        def commit_wrapper(record, slot, commit):
            entry = {
                key: ("KEEP" if value is tasks.KEEP else value)
                for key, value in commit.__dict__.items()
            }
            entry["task_id"] = record.task_id
            result = original_commit(record, slot, commit)
            entry["after"] = {
                "state": record.state,
                "reason": record.reason,
                "input_step": record.input_step,
                "reply_step": record.reply_step,
                "pending_background": record.pending_background,
            }
            self.commits.append(entry)
            self._notify()
            return result

        def release_wrapper(*args, **kwargs):
            result = original_release(*args, **kwargs)
            self._notify()
            return result

        manager.commit_observation = commit_wrapper
        manager.release_slot = release_wrapper

    def _notify(self) -> None:
        if self._closed:
            return
        try:
            self.loop.call_soon_threadsafe(self._notify_loop)
        except RuntimeError:
            pass

    def _notify_loop(self) -> None:
        if self._closed:
            return
        event = self._change_event
        self._change_event = asyncio.Event()
        event.set()

    def next_req(self) -> str:
        self._rid += 1
        return f"{self._rid:032x}"

    async def status(self, task_id: str) -> dict:
        return await self.app.dispatch(
            "status", {"task_id": task_id}, self.next_req())

    async def wait_now(self, task_id: str) -> dict:
        return await self.app.dispatch(
            "wait", {"task_id": task_id, "timeout_seconds": 0}, self.next_req())

    async def session_status(self, cid: str | None = None) -> dict:
        return await self.app.dispatch(
            "status", {"conversation_id": cid or self.cid}, self.next_req())

    async def stop(self, *, fully_idle: bool = True, reason: str = "NO_TOOL_CALL",
                   cid: str | None = None, root: str = ""):
        from hook import Stop
        cid = cid or self.cid
        inbox = self.app.inboxes[cid]
        needed = max(inbox.started_ns, self._stop_ns) + 1
        deadline = time.monotonic() + 2.0
        while time.monotonic_ns() <= needed:
            if time.monotonic() > deadline:
                raise AssertionError("无法生成晚于收件窗口的单调 Stop 时间")
            await asyncio.sleep(0.001)
        now = time.monotonic_ns()
        self._stop_ns = now
        stop = Stop(cid, root, fully_idle, reason, now, secrets.token_hex(16))
        if not self.app.receive_stop(stop):
            raise AssertionError(f"Stop 未被接收: {stop!r}")
        self._notify()
        return stop

    def _slot_for(self, task_id: str):
        for slot in self.app.manager.slots.values():
            if slot.task_id == task_id:
                return slot
        return None

    def _diagnostics(self) -> str:
        tasks = {
            task_id: (record.state, record.reason, record.input_step,
                      record.reply_step, record.pending_background)
            for task_id, record in self.app.manager.tasks.items()
        }
        slots = {
            cid: (slot.task_id, slot.activity, slot.version,
                  len(slot.waiters), slot.last_notice_step)
            for cid, slot in self.app.manager.slots.items()
        }
        return (f"wait_seq={self.wait_seq} obs_waiting={self.obs_waiting} "
                f"refresh_started={self.obs_refresh_started} tasks={tasks} slots={slots}")

    async def wait_until(self, predicate, message: str, timeout: float = 5.0):
        async def loop():
            while True:
                event = self._change_event
                value = predicate()
                if value:
                    return value
                await event.wait()

        try:
            return await asyncio.wait_for(loop(), timeout)
        except (asyncio.TimeoutError, TimeoutError):
            raise AssertionError(f"{message}; {self._diagnostics()}") from None

    async def sync(self, task_id: str, *, timeout: float = 5.0) -> None:
        base_refresh = self.obs_refresh_started
        base_seq = self.wait_seq
        for slot in self.app.manager.slots.values():
            slot.wake.set()

        def processed():
            for record in self.wait_records:
                if (record["seq"] > base_seq
                        and record["refresh_started"] > base_refresh):
                    return record
            if self._slot_for(task_id) is None:
                return "released"
            return None

        await self.wait_until(processed, f"观察器未处理新状态 task={task_id}", timeout)

    async def advance_retry(self, task_id: str, *, timeout: float = 5.0) -> None:
        def ready():
            obs = self.current_obs
            if (obs is None or not self.obs_waiting or obs.schedule.retry_at is None
                    or self._slot_for(task_id) is None):
                return None
            return obs

        obs = await self.wait_until(
            ready, f"等待复查截止点 task={task_id}", timeout)
        target = obs.schedule.retry_at
        before = obs.schedule.retries_done
        self.clock.set_at_least(target)
        await self.sync(task_id, timeout=timeout)

        def advanced():
            if self._slot_for(task_id) is None:
                return True
            if obs.schedule.retries_done > before:
                return True
            if obs.schedule.retry_at is not None and obs.schedule.retry_at > target:
                return True
            return False

        await self.wait_until(advanced, f"复查未见推进 task={task_id}", timeout)

    async def finish_budget(self, task_id: str, *, max_retries: int = 8,
                            timeout: float = 5.0) -> dict:
        """推进单调时钟复查直到离开 verifying；不依赖真实等待或固定次数重置细节。"""
        snapshot = await self.status(task_id)
        for _ in range(max_retries):
            if snapshot["state"] != "verifying" or self._slot_for(task_id) is None:
                break
            await self.advance_retry(task_id, timeout=timeout)
            snapshot = await self.status(task_id)
        return snapshot

    def agentapi_calls(self) -> list[list[str]]:
        return read_recorded_args_log(self.agentapi_log)

    def create_log_calls(self) -> list[dict]:
        return read_json_lines(self.create_log)

    async def close(self) -> None:
        if self._closed:
            return
        self.app.shutdown()
        tasks = {task for task in self.observer_tasks if not task.done()}
        for slot in list(self.app.manager.slots.values()):
            if slot.observe is not None and not slot.observe.done():
                tasks.add(slot.observe)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._closed = True

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()


def write_long_rounds(home: Path, rounds: int, *, cid: str = "c1",
                      k: int = 2048, reply_chars: int = 8200):
    """生成 §5.2 的紧凑主/全文记录，主记录回复按 k 截断。"""
    main_rows: list[dict] = []
    full_rows: list[dict] = []
    full_text = "x" * reply_chars
    for index in range(rounds):
        input_step = index * 2
        reply_step = input_step + 1
        user = make_user_input(input_step, "...")
        full_reply = make_reply(reply_step, full_text)
        main_reply = make_truncated_row(full_reply, k)
        main_rows.extend([user, main_reply])
        full_rows.extend([user, full_reply])
    main_path, full_path = transcript_logs(home, cid)
    _write_jsonl(main_path, main_rows)
    _write_jsonl(full_path, full_rows)
    return main_path, full_path, main_rows, full_rows


@contextmanager
def _measure_file_reads(paths: dict[str, Path]):
    from storage import files as files_mod
    tracked = {Path(path).resolve(): name for name, path in paths.items()}
    sizes = {name: Path(path).stat().st_size for name, path in paths.items()}
    counters = {
        "main_open_count": 0,
        "main_scan_passes": 0,
        "main_read_calls": 0,
        "main_bytes_read": 0,
        "full_open_count": 0,
        "full_scan_passes": 0,
        "full_read_calls": 0,
        "full_bytes_read": 0,
    }
    fd_paths: dict[int, str | None] = {}
    fd_bytes: dict[int, int] = {}
    fd_scan_counted: dict[int, bool] = {}
    original_open = files_mod.open_relative
    original_read = os.read
    original_pread = os.pread

    def tracked_open(path, root, *, directory: bool = False):
        fd = original_open(path, root, directory=directory)
        if fd is not None:
            if directory:
                return fd
            try:
                resolved = Path(path).resolve()
            except OSError:
                resolved = Path(path)
            name = tracked.get(resolved)
            fd_paths[fd] = name
            fd_bytes[fd] = 0
            fd_scan_counted[fd] = False
            if name is not None:
                counters[f"{name}_open_count"] += 1
        return fd

    def account_read(fd: int, data: bytes) -> None:
        name = fd_paths.get(fd)
        if name is not None:
            counters[f"{name}_bytes_read"] += len(data)
            if data:
                counters[f"{name}_read_calls"] += 1
                fd_bytes[fd] = fd_bytes.get(fd, 0) + len(data)
                # 完整扫描按单次打开读到完整文件内容计数；定位后的额外小读取只计入字节。
                if (not fd_scan_counted.get(fd)
                        and fd_bytes[fd] >= sizes.get(name, 0)):
                    counters[f"{name}_scan_passes"] += 1
                    fd_scan_counted[fd] = True

    def tracked_read(fd: int, size: int) -> bytes:
        data = original_read(fd, size)
        account_read(fd, data)
        return data

    def tracked_pread(fd: int, size: int, offset: int) -> bytes:
        data = original_pread(fd, size, offset)
        account_read(fd, data)
        return data

    files_mod.open_relative = tracked_open
    os.read = tracked_read
    os.pread = tracked_pread
    try:
        yield counters
    finally:
        files_mod.open_relative = original_open
        os.read = original_read
        os.pread = original_pread


def cold_start_read_metrics(rounds: int, *, cid: str = "c1") -> dict:
    """在临时 HOME 中写入 §5.2 样本并测量一次冷启动 baseline() 的真实文件读取。"""
    import tempfile
    from storage import transcript

    with tempfile.TemporaryDirectory() as td:
        home = Path(td)
        main_path, full_path, main_rows, full_rows = write_long_rounds(
            home, rounds, cid=cid)
        reader = transcript.TranscriptReader(cid, root=home)
        with _measure_file_reads({"main": main_path, "full": full_path}) as counts:
            baseline = reader.baseline()
        metrics = dict(counts)
        metrics.update({
            "rounds": rounds,
            "main_rows": len(main_rows),
            "full_rows": len(full_rows),
            "main_file_bytes": main_path.stat().st_size,
            "full_file_bytes": full_path.stat().st_size,
            "full_read_mib": round(counts["full_bytes_read"] / (1024 * 1024), 3),
            "baseline_last_step": baseline.last_step,
            "baseline_last_reply_step": baseline.reply_step,
        })
        return metrics


def start_sidecar_with_wait_marker(home: Path, marker_path: Path,
                                   extra_env: dict | None = None) -> subprocess.Popen:
    """启动真实 Sidecar 进程，并在 wait 登记等待者后写标记文件。"""
    launcher = home / ".wait-marker-sidecar.py"
    launcher.write_text(
        "import pathlib, sys\n"
        f"sys.path.insert(0, {str(PLUGIN)!r})\n"
        "import sidecar\n"
        "_original_attach = sidecar.TaskManager.attach_waiter\n"
        "def _attach_waiter(self, record, event):\n"
        "    handle = _original_attach(self, record, event)\n"
        f"    pathlib.Path({str(marker_path)!r}).write_text('attached\\n', encoding='utf-8')\n"
        "    return handle\n"
        "sidecar.TaskManager.attach_waiter = _attach_waiter\n"
        "raise SystemExit(sidecar.main())\n",
        encoding="utf-8")
    return subprocess.Popen(
        [sys.executable, "-I", "-B", str(launcher)],
        cwd=str(home), env=make_env(home, extra_env),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
