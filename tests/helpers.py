"""离线测试夹具：隔离 HOME、模拟 HTTP/Unix 服务与子进程入口。"""

from __future__ import annotations

import json
import os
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
                          sleep: float = 0.0) -> Path:
    if mode == "wrapper":
        path = home / ".gemini" / "antigravity" / "bin" / "agentapi"
    else:
        path = home / "bin" / "fake-host"
    path.parent.mkdir(parents=True, exist_ok=True)
    script = (
        f"#!{sys.executable}\n"
        "import json,sys,time\n"
        f"open({str(record_path)!r},'w',encoding='utf-8').write(json.dumps(sys.argv[1:],ensure_ascii=False))\n"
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
