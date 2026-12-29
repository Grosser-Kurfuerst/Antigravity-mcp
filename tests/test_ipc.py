import json
import os
import secrets
import signal
import socket
import stat
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from helpers import (
    MockUpstream,
    ensure_runtime_dir,
    isolated_env,
    run_cli,
    runtime_paths_for,
    single_json,
    start_sidecar,
    stop_process,
    wait_sidecar_ready,
    write_capabilities,
)

import ipc
import sidecar
from hook import Stop
from observation.decision import Activity
from observation.observer import StopInbox
from upstream import conversations


def make_socket_file(path: Path, mode: int = 0o600) -> socket.socket:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.bind(str(path))
    os.chmod(path, mode)
    return sock


class IpcDirectoryTests(unittest.TestCase):
    def test_listeners_lock_stale_and_cleanup(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                paths = ipc.runtime_paths()
                with ipc.listeners() as (stop_sock, control_sock):
                    root_info = paths.root.lstat()
                    self.assertTrue(stat.S_ISDIR(root_info.st_mode))
                    self.assertEqual(stat.S_IMODE(root_info.st_mode), 0o700)
                    for path in (paths.control, paths.stop):
                        info = path.lstat()
                        self.assertTrue(stat.S_ISSOCK(info.st_mode))
                        self.assertEqual(stat.S_IMODE(info.st_mode), 0o600)
                    self.assertGreater(stop_sock.fileno(), 0)
                    self.assertGreater(control_sock.fileno(), 0)
                    with self.assertRaises(ipc.IpcError) as ctx:
                        with ipc.listeners():
                            pass
                    self.assertEqual(ctx.exception.code, "instance_locked")
                    self.assertTrue(paths.control.exists())
                    self.assertTrue(paths.stop.exists())
                self.assertFalse(paths.control.exists())
                self.assertFalse(paths.stop.exists())
                self.assertTrue(paths.root.is_dir())

                stale = []
                for path in (paths.control, paths.stop):
                    sock = make_socket_file(path, 0o600)
                    stale.append((path, path.lstat().st_ino))
                    sock.close()
                with ipc.listeners():
                    for path, old_ino in stale:
                        self.assertNotEqual(path.lstat().st_ino, old_ino)
                self.assertFalse(paths.control.exists())

    def test_unsafe_directory_and_paths_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                paths = ipc.runtime_paths()
                ensure_runtime_dir(home)
                os.chmod(paths.root, 0o755)
                with self.assertRaises(ipc.IpcError) as ctx:
                    with ipc.listeners():
                        pass
                self.assertEqual(ctx.exception.code, "permission_denied")
                with self.assertRaises(ipc.IpcError) as ctx:
                    with ipc.connect(paths.control, 0.2):
                        pass
                self.assertEqual(ctx.exception.code, "permission_denied")

        scenarios = ["regular", "symlink", "wrong_mode"]
        for scenario in scenarios:
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with isolated_env(home):
                    paths = ipc.runtime_paths()
                    ensure_runtime_dir(home)
                    if scenario == "regular":
                        paths.control.write_text("x", encoding="utf-8")
                        os.chmod(paths.control, 0o600)
                        with self.assertRaises(ipc.IpcError) as ctx:
                            with ipc.listeners():
                                pass
                        self.assertEqual(ctx.exception.code, "permission_denied")
                        self.assertTrue(paths.control.is_file())
                    elif scenario == "symlink":
                        target = home / "target"
                        target.write_text("x", encoding="utf-8")
                        os.symlink(target, paths.stop)
                        with self.assertRaises(ipc.IpcError) as ctx:
                            with ipc.listeners():
                                pass
                        self.assertEqual(ctx.exception.code, "permission_denied")
                        self.assertTrue(paths.stop.is_symlink())
                    else:
                        sock = make_socket_file(paths.control, 0o644)
                        sock.listen(1)
                        sock.close()
                        with self.assertRaises(ipc.IpcError) as ctx:
                            with ipc.listeners():
                                pass
                        self.assertEqual(ctx.exception.code, "permission_denied")
                        self.assertTrue(paths.control.exists())

    def test_client_connection_rejections(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                paths = ipc.runtime_paths()
                with self.assertRaises(ipc.IpcError) as ctx:
                    with ipc.connect(paths.control, 0.2):
                        pass
                self.assertEqual(ctx.exception.code, "unavailable")

                ensure_runtime_dir(home)
                with self.assertRaises(ipc.IpcError) as ctx:
                    with ipc.connect(paths.control, 0.2):
                        pass
                self.assertEqual(ctx.exception.code, "unavailable")

                sock = make_socket_file(paths.control, 0o644)
                sock.listen(1)
                try:
                    with self.assertRaises(ipc.IpcError) as ctx:
                        with ipc.connect(paths.control, 0.2):
                            pass
                    self.assertEqual(ctx.exception.code, "permission_denied")
                finally:
                    sock.close()
                    paths.control.unlink(missing_ok=True)

                target = home / "target"
                target.write_text("x", encoding="utf-8")
                os.symlink(target, paths.control)
                with self.assertRaises(ipc.IpcError) as ctx:
                    with ipc.connect(paths.control, 0.2):
                        pass
                self.assertEqual(ctx.exception.code, "permission_denied")

    def test_path_too_long(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / ("a" * 60) / ("b" * 60)
            home.mkdir(parents=True)
            with isolated_env(home):
                paths = ipc.runtime_paths()
                self.assertGreater(len(os.fsencode(paths.control)), 107)
                with self.assertRaises(ipc.IpcError) as ctx:
                    with ipc.listeners():
                        pass
                self.assertEqual(ctx.exception.code, "runtime_path_too_long")
                self.assertFalse(paths.root.exists())
                with self.assertRaises(ipc.IpcError) as ctx:
                    with ipc.connect(paths.control, 0.2):
                        pass
                self.assertEqual(ctx.exception.code, "runtime_path_too_long")

    def test_frame_codec_and_peer_credentials(self):
        self.assertEqual(ipc.parse_json_object('{"a":"中文"}'.encode("utf-8")), {"a": "中文"})
        bad = [
            b'{"a":1,"a":2}',
            b"\xff",
            b"[]",
            b'{"a":NaN}',
            b'{"a":Infinity}',
            b"",
        ]
        for raw in bad:
            with self.subTest(raw=raw):
                with self.assertRaises(ipc.IpcError) as ctx:
                    ipc.parse_json_object(raw)
                self.assertEqual(ctx.exception.code, "protocol_mismatch")

        encoded = ipc.encode_frame({"text": "中文"})
        self.assertTrue(encoded.endswith(b"\n"))
        self.assertIn("中文".encode("utf-8"), encoded)
        with self.assertRaises(ipc.IpcError) as ctx:
            ipc.encode_frame({"value": float("nan")})
        self.assertEqual(ctx.exception.code, "protocol_mismatch")
        with self.assertRaises(ipc.IpcError) as ctx:
            ipc.encode_frame({"value": "x" * 20}, 10)
        self.assertEqual(ctx.exception.code, "resource_limit")

        for raw, limit, code in [
            (b'{"a":1}', 64, "transport_error"),
            (b'{"a":1,"a":2}\n', 64, "protocol_mismatch"),
            (b'{"abcdefghij"}\n', 5, "protocol_mismatch"),
        ]:
            left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                right.sendall(raw)
                right.close()
                left.settimeout(1)
                with self.subTest(raw=raw):
                    with self.assertRaises(ipc.IpcError) as ctx:
                        ipc.recv_frame(left, limit)
                    self.assertEqual(ctx.exception.code, code)
            finally:
                left.close()
                right.close()

        left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            ipc.check_peer(left)
            with mock.patch.object(ipc, "peer_credentials",
                                   return_value=(123, os.getuid() + 1, os.getgid())):
                with self.assertRaises(ipc.IpcError) as ctx:
                    ipc.check_peer(left)
                self.assertEqual(ctx.exception.code, "permission_denied")
            with self.assertRaises(ipc.IpcError) as ctx:
                ipc.check_peer(left, expected_uid=os.getuid() + 1)
            self.assertEqual(ctx.exception.code, "permission_denied")
        finally:
            left.close()
            right.close()

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                paths = ipc.runtime_paths()
                ensure_runtime_dir(home)
                server = make_socket_file(paths.control, 0o600)
                server.listen(1)
                try:
                    with mock.patch.object(ipc, "peer_credentials",
                                           return_value=(123, os.getuid() + 1, os.getgid())):
                        with self.assertRaises(ipc.IpcError) as ctx:
                            with ipc.connect(paths.control, 0.5):
                                pass
                        self.assertEqual(ctx.exception.code, "permission_denied")
                finally:
                    server.close()
                    paths.control.unlink(missing_ok=True)


def open_control(home: Path):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(2.0)
    sock.connect(str(runtime_paths_for(home).control))
    handshake = ipc.recv_frame(sock, ipc.CONTROL_LIMIT)
    return sock, handshake


def raw_status(home: Path, cid: str = "c1") -> dict:
    sock, handshake = open_control(home)
    try:
        request = {
            "version": 1,
            "instance_id": handshake["instance_id"],
            "request_id": secrets.token_hex(16),
            "op": "status",
            "args": {"conversation_id": cid},
        }
        ipc.send_frame(sock, request, ipc.CONTROL_LIMIT)
        return ipc.recv_frame(sock, ipc.CONTROL_LIMIT)
    finally:
        sock.close()


class SidecarProcessTests(unittest.TestCase):
    def start_environment(self, td: str):
        home = Path(td)
        write_capabilities(home)
        upstream = MockUpstream()
        valid = {
            "conversation": {
                "id": "c1",
                "metadata": {"projectId": "p1"},
                "annotations": {"title": "测试会话"},
                "state": {"runState": "RUN_STATE_IDLE"},
            }
        }
        upstream.responder = lambda method, path, headers, body: (
            200, {"Content-Type": "application/json"},
            json.dumps(valid, ensure_ascii=False).encode("utf-8"),
        )
        upstream.start()
        extra = {
            "ANTIGRAVITY_LS_ADDRESS": upstream.address,
            "ANTIGRAVITY_CSRF_TOKEN": "fake-token",
        }
        return home, upstream, extra

    def test_sidecar_bad_frames_and_stop_channel(self):
        with tempfile.TemporaryDirectory() as td:
            home, upstream, extra = self.start_environment(td)
            proc = start_sidecar(home, extra)
            try:
                handshake = wait_sidecar_ready(home, proc)
                self.assertEqual(set(handshake), {"version", "instance_id"})
                self.assertEqual(handshake["version"], 1)
                self.assertRegex(handshake["instance_id"], r"^[a-f0-9]{32}$")

                result = run_cli(home, ["status", "--session", "c1", "--json"])
                self.assertEqual(result.returncode, 0, result.stderr)
                payload = single_json(result.stdout)
                self.assertTrue(payload["ok"])
                self.assertEqual(payload["data"]["project_id"], "p1")
                self.assertEqual(payload["data"]["activity"], "unknown")
                self.assertNotIn("warnings", payload["data"])

                malformed_frames = [
                    (b'{"version":1}', False),
                    (b"\xff\n", False),
                    (b'{"version":1,"version":1}\n', False),
                    (b"[]\n", False),
                    (b'{"version":1}\n', True),
                    (json.dumps({
                        "version": 1, "instance_id": handshake["instance_id"],
                        "request_id": secrets.token_hex(16), "op": "status",
                        "args": {"conversation_id": "c1"}, "extra": 1,
                    }).encode() + b"\n", True),
                ]
                for raw, expect_response in malformed_frames:
                    with self.subTest(raw=raw[:40]):
                        sock, _ = open_control(home)
                        try:
                            sock.sendall(raw)
                            if expect_response:
                                response = ipc.recv_frame(sock, ipc.CONTROL_LIMIT)
                                self.assertFalse(response["ok"])
                                self.assertEqual(response["error"]["code"], "invalid_request")
                        finally:
                            sock.close()
                    response = raw_status(home)
                    self.assertTrue(response["ok"])

                sock, _ = open_control(home)
                try:
                    sock.sendall(b" " * (ipc.CONTROL_LIMIT + 1) + b"\n")
                except OSError:
                    pass
                finally:
                    sock.close()
                self.assertTrue(raw_status(home)["ok"])

                before = len(upstream.requests)
                sock, hs = open_control(home)
                try:
                    request = {
                        "version": 1, "instance_id": hs["instance_id"],
                        "request_id": secrets.token_hex(16), "op": "status",
                        "args": {"conversation_id": "c1"},
                    }
                    frame = ipc.encode_frame(request, ipc.CONTROL_LIMIT)
                    sock.sendall(frame + frame)
                    first = ipc.recv_frame(sock, ipc.CONTROL_LIMIT)
                    self.assertTrue(first["ok"])
                    sock.settimeout(1.0)
                    self.assertEqual(sock.recv(16), b"")
                finally:
                    sock.close()
                self.assertEqual(len(upstream.requests), before + 1)

                before = len(upstream.requests)
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(2.0)
                try:
                    sock.connect(str(runtime_paths_for(home).stop))
                    control_shape = {
                        "version": 1, "instance_id": handshake["instance_id"],
                        "request_id": secrets.token_hex(16), "op": "status",
                        "args": {"conversation_id": "c1"},
                    }
                    sock.sendall(ipc.encode_frame(control_shape, ipc.CONTROL_LIMIT))
                    self.assertEqual(sock.recv(16), b"")
                finally:
                    sock.close()
                self.assertEqual(len(upstream.requests), before)

                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(2.0)
                try:
                    sock.connect(str(runtime_paths_for(home).stop))
                    stop_frame = {
                        "conversation": "c1", "root": "", "fully_idle": True,
                        "reason": "NO_TOOL_CALL", "started_ns": time.monotonic_ns(),
                        "event_id": secrets.token_hex(16),
                    }
                    sock.sendall(ipc.encode_frame(stop_frame, ipc.STOP_LIMIT))
                    self.assertEqual(sock.recv(16), b"")
                finally:
                    sock.close()
                self.assertTrue(raw_status(home)["ok"])
            finally:
                rc, out, err = stop_process(proc)
                upstream.stop()
                self.assertEqual(rc, 0)
                self.assertEqual(out, b"")
                self.assertNotIn(b"fake-token", err)
                self.assertNotIn(b"c1", err)
                self.assertFalse(runtime_paths_for(home).control.exists())
                self.assertFalse(runtime_paths_for(home).stop.exists())

    def test_invalid_raw_frames_are_rejected_before_any_write(self):
        with tempfile.TemporaryDirectory() as td:
            home, upstream, extra = self.start_environment(td)
            proc = start_sidecar(home, extra)
            try:
                handshake = wait_sidecar_ready(home, proc)
                before = len(upstream.requests)
                invalid_requests = [
                    {
                        "version": 1, "instance_id": handshake["instance_id"],
                        "request_id": secrets.token_hex(16), "op": "start",
                        "args": {"project_id": "p1", "prompt": " "},
                    },
                    {
                        "version": 1, "instance_id": handshake["instance_id"],
                        "request_id": secrets.token_hex(16), "op": "send",
                        "args": {"conversation_id": "c1", "prompt": "x",
                                 "model": "bad model"},
                    },
                    {
                        "version": 1, "instance_id": handshake["instance_id"],
                        "request_id": secrets.token_hex(16), "op": "start",
                        "args": {"project_id": "p1", "prompt": "x", "extra": 1},
                    },
                    {
                        "version": 1, "instance_id": handshake["instance_id"],
                        "request_id": "bad", "op": "start",
                        "args": {"project_id": "p1", "prompt": "x"},
                    },
                    {
                        "version": 1, "instance_id": "f" * 32,
                        "request_id": secrets.token_hex(16), "op": "start",
                        "args": {"project_id": "p1", "prompt": "x"},
                    },
                ]
                for payload in invalid_requests:
                    with self.subTest(payload=payload):
                        sock, _ = open_control(home)
                        try:
                            sock.sendall(json.dumps(payload).encode("utf-8") + b"\n")
                            response = ipc.recv_frame(sock, ipc.CONTROL_LIMIT)
                        finally:
                            sock.close()
                        self.assertIs(response["ok"], False)
                        self.assertIn(response["error"]["code"],
                                      ("invalid_request", "protocol_mismatch"))
                self.assertEqual(len(upstream.requests), before)
                self.assertTrue(raw_status(home)["ok"])
            finally:
                stop_process(proc)
                upstream.stop()

    def test_second_instance_fails_and_signal_cleanup(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                result = run_cli(home, ["status", "--session", "c1", "--json"])
                self.assertEqual(result.returncode, 4, result.stderr)
                self.assertEqual(single_json(result.stdout)["error"]["code"], "unavailable")
                self.assertFalse(runtime_paths_for(home).root.exists())

            proc1 = start_sidecar(home)
            try:
                wait_sidecar_ready(home, proc1)
                paths = runtime_paths_for(home)
                before = {
                    "control": (paths.control.lstat().st_ino, paths.control.lstat().st_dev),
                    "stop": (paths.stop.lstat().st_ino, paths.stop.lstat().st_dev),
                }
                proc2 = start_sidecar(home)
                out, err = proc2.communicate(timeout=4)
                self.assertNotEqual(proc2.returncode, 0)
                self.assertIn(b"instance_locked", err)
                self.assertIsNone(proc1.poll())
                self.assertEqual(
                    (paths.control.lstat().st_ino, paths.control.lstat().st_dev),
                    before["control"],
                )
                self.assertEqual(
                    (paths.stop.lstat().st_ino, paths.stop.lstat().st_dev),
                    before["stop"],
                )
                with isolated_env(home):
                    result = run_cli(home, ["status", "--session", "c1", "--json"])
                self.assertEqual(result.returncode, 4)
                self.assertEqual(single_json(result.stdout)["error"]["code"], "upstream_unavailable")
            finally:
                rc, out, err = stop_process(proc1)
            self.assertEqual(rc, 0)
            paths = runtime_paths_for(home)
            self.assertFalse(paths.control.exists())
            self.assertFalse(paths.stop.exists())

            with isolated_env(home):
                result = run_cli(home, ["status", "--session", "c1", "--json"])
            self.assertEqual(result.returncode, 4)
            self.assertEqual(single_json(result.stdout)["error"]["code"], "unavailable")

            proc3 = start_sidecar(home)
            try:
                wait_sidecar_ready(home, proc3)
            finally:
                rc, out, err = stop_process(proc3, signal.SIGINT)
            self.assertEqual(rc, 0)
            self.assertFalse(paths.control.exists())
            self.assertFalse(paths.stop.exists())
            self.assertNotIn(b"fake-token", err)
            self.assertNotIn(b"c1", err)


class SidecarDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_dispatch_status_validation_and_not_implemented(self):
        calls = []

        async def fake_get(cid):
            calls.append(cid)
            return conversations.Conversation(
                "c1", "p1", None, "RUN_STATE_IDLE", ()
            )

        app = sidecar.Sidecar(instance_id="a" * 32, get_conversation=fake_get)
        task_id = "a" * 32 + "." + "b" * 32
        data = await app.dispatch("status", {"conversation_id": "c1"}, "c" * 32)
        self.assertEqual(calls, ["c1"])
        self.assertEqual(data, {
            "conversation_id": "c1", "project_id": "p1", "environment_id": None,
            "run_state": "RUN_STATE_IDLE", "activity": "unknown", "active_task_id": None,
        })

        with self.assertRaises(sidecar.SidecarError) as ctx:
            await app.dispatch("wait", {"task_id": task_id, "timeout_seconds": 0}, "d" * 32)
        self.assertEqual(ctx.exception.code, "task_unavailable")
        for index, args in enumerate([
            {"task_id": task_id},
            {"task_id": task_id, "offset": 0, "limit": 10},
        ]):
            with self.subTest(op="status", args=args):
                with self.assertRaises(sidecar.SidecarError) as ctx:
                    await app.dispatch("status", args, f"{index + 1:032x}")
                self.assertEqual(ctx.exception.code, "task_unavailable")

        invalid = [
            ("unknown", {}),
            ("status", []),
            ("projects", {"unknown": 1}),
            ("projects", {"page_size": True}),
            ("projects", {"page_size": 101}),
            ("sessions", {}),
            ("start", {"project_id": "p1", "prompt": " "}),
            ("start", {"project_id": "p1", "prompt": "a\x00b"}),
            ("start", {"project_id": "p1", "prompt": "x", "title": "a\nb"}),
            ("start", {"project_id": "p1", "prompt": "x", "model": "bad model"}),
            ("send", {"conversation_id": "c1", "prompt": "x",
                      "expected_environment_id": True}),
            ("status", {"conversation_id": "c1", "task_id": task_id}),
            ("status", {"conversation_id": "c1", "offset": 0}),
            ("status", {"conversation_id": "bad/id"}),
            ("wait", {"task_id": task_id, "timeout_seconds": -1}),
            ("wait", {"task_id": "bad"}),
        ]
        for op, args in invalid:
            with self.subTest(op=op, args=args):
                with self.assertRaises(sidecar.SidecarError) as ctx:
                    await app.dispatch(op, args, "c" * 32)
                self.assertEqual(ctx.exception.code, "invalid_request")

    async def test_response_schema_version_instance_and_errors(self):
        async def upstream_fail(cid):
            raise conversations.ConversationError(
                "upstream_unavailable", conversations.UPSTREAM_MESSAGE
            )

        app = sidecar.Sidecar(instance_id="a" * 32, get_conversation=upstream_fail)
        request_id = "b" * 32
        valid = {
            "version": 1, "instance_id": "a" * 32, "request_id": request_id,
            "op": "status", "args": {"conversation_id": "c1"},
        }

        for mutate, code in [
            (lambda r: r.update(version=2), "protocol_mismatch"),
            (lambda r: r.update(instance_id="d" * 32), "protocol_mismatch"),
            (lambda r: r.update(extra=1), "invalid_request"),
            (lambda r: r.pop("args"), "invalid_request"),
            (lambda r: r.update(request_id="BAD"), "invalid_request"),
        ]:
            request = dict(valid)
            mutate(request)
            response = await app._respond(request)
            self.assertFalse(response["ok"])
            self.assertEqual(response["error"]["code"], code)

        response = await app._respond(valid)
        self.assertFalse(response["ok"])
        self.assertEqual(response["error"]["code"], "upstream_unavailable")
        self.assertEqual(response["error"]["message"], conversations.UPSTREAM_MESSAGE)

    async def test_registered_inbox_and_unmanaged_drop(self):
        app = sidecar.Sidecar(instance_id="a" * 32)
        event = Stop("c1", "", False, "NO_TOOL_CALL", 1000, secrets.token_hex(16))
        self.assertFalse(app.receive_stop(event))
        self.assertEqual(app.inboxes, {})

        inbox = StopInbox("c1", started_ns=1, clock=lambda: 10**12)
        app.register_inbox(inbox)
        self.assertTrue(app.receive_stop(event))
        self.assertFalse(app.receive_stop(event))
        self.assertEqual(await inbox.next_activity(), Activity(False, "NO_TOOL_CALL"))
        future = Stop("c1", "", True, "NO_TOOL_CALL", time.monotonic_ns() + 10**9,
                      secrets.token_hex(16))
        self.assertFalse(app.receive_stop(future))
        app.unregister_inbox("c1", inbox)
        self.assertFalse(app.receive_stop(event))
        with self.assertRaises(ValueError):
            Stop("c1", "c2", True, "NO_TOOL_CALL", 100, secrets.token_hex(16))
        with self.assertRaises(ValueError):
            Stop("c1", "", True, "no_tool_call", 100, secrets.token_hex(16))


if __name__ == "__main__":
    unittest.main()
