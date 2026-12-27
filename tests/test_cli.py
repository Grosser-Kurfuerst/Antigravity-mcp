import contextlib
import io
import json
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from helpers import MockControlServer, isolated_env, run_cli, single_json

import cli
import ipc

TASK_ID = "a" * 32 + "." + "b" * 32


class CliProcessTests(unittest.TestCase):
    def test_help_offline_from_non_repo_cwd(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            cwd = home / "work"
            cwd.mkdir()
            result = run_cli(home, ["--help"], cwd=cwd)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stderr, b"")
            for command in (b"projects", b"sessions", b"start", b"send", b"status", b"wait"):
                self.assertIn(command, result.stdout)
            for command in ("projects", "sessions", "start", "send", "status", "wait"):
                result = run_cli(home, [command, "--help"], cwd=cwd)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(b"usage: agy-bridge", result.stdout)
            self.assertFalse((home / ".agy-bridge").exists())

    def test_argument_and_prompt_errors_are_single_json(self):
        cases = [
            ([], b""),
            (["bogus"], b""),
            (["status"], b""),
            (["status", "--session", "bad/id"], b""),
            (["status", TASK_ID, "--session", "c1"], b""),
            (["status", "--session", "c1", "--offset", "1"], b""),
            (["status", "--session", "c1", "--session", "c2"], b""),
            (["status", "not-a-task"], b""),
            (["wait", "bad"], b""),
            (["projects", "--page-size", "0"], b""),
            (["projects", "--page-size", "101"], b""),
            (["projects", "--page-size", "1.5"], b""),
            (["projects", "--page-size", "-1"], b""),
            (["projects", "--page-size", "99999999999999999999"], b""),
            (["projects", "--page-size", "1", "--page-size", "2"], b""),
            (["projects", "--page", "5"], b""),
            (["projects", "--cursor", ""], b""),
            (["projects", "--cursor", "a\nb"], b""),
            (["wait", TASK_ID, "--timeout", "-1"], b""),
            (["wait", TASK_ID, "--timeout", "1.5"], b""),
            (["wait", TASK_ID, "--timeout", "abc"], b""),
            (["wait", TASK_ID, "--timeout", str(2**31)], b""),
            (["start", "--project", "p1"], b""),
            (["start", "--project", "bad/id", "--stdin"], b"x"),
            (["start", "--project", "p1", "--stdin", "--stdin"], b"x"),
            (["start", "--project", "p1", "--stdin", "--model", "bad model"], b"x"),
            (["start", "--project", "p1", "--stdin", "--model", ""], b"x"),
            (["start", "--project", "p1", "--stdin", "--title", "a\nb"], b"x"),
            (["start", "--project", "p1", "--stdin", "--title", "   "], b"x"),
            (["start", "--project", "p1", "--stdin", "--title", "中" * 200], b"x"),
            (["start", "--project", "p1", "--stdin"], b""),
            (["start", "--project", "p1", "--stdin"], b"   \n\t"),
            (["start", "--project", "p1", "--stdin"], b"\xff"),
            (["start", "--project", "p1", "--stdin"], b"a\x00b"),
            (["start", "--project", "p1", "--stdin"], b"a" * (64 * 1024 + 1)),
            (["send", "--session", "c1"], b""),
            (["send", "--session", "c1", "--stdin"], b" "),
        ]
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            for args, stdin in cases:
                with self.subTest(args=args, stdin=stdin[:20]):
                    result = run_cli(home, [*args, "--json"], stdin=stdin)
                    self.assertEqual(result.returncode, 2, result.stderr)
                    payload = single_json(result.stdout)
                    self.assertEqual(payload["version"], 1)
                    self.assertIs(payload["ok"], False)
                    self.assertEqual(payload["error"]["code"], "invalid_argument")
                    self.assertIsInstance(payload["error"]["message"], str)
                    self.assertNotIn(b"Traceback", result.stderr)
                    self.assertNotIn(b"Traceback", result.stdout)
            self.assertFalse((home / ".agy-bridge").exists())

            duplicate = run_cli(home, ["--json", "--json", "status", "--session", "c1"])
            self.assertEqual(duplicate.returncode, 2)
            self.assertEqual(single_json(duplicate.stdout)["error"]["code"], "invalid_argument")

            human = run_cli(home, ["status", "--session", "bad/id"])
            self.assertEqual(human.returncode, 2)
            self.assertEqual(human.stdout, b"")
            self.assertNotIn(b"Traceback", human.stderr)
            self.assertTrue(human.stderr)

    def test_status_session_protocol_and_output(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            data = {
                "conversation_id": "c1", "project_id": "p1", "environment_id": None,
                "run_state": "RUN_STATE_IDLE", "activity": "unknown",
                "active_task_id": None, "warnings": ["transcript_unreadable"],
            }
            response = {"version": 1, "ok": True, "data": data}
            with MockControlServer(home, responder=lambda request: response) as server:
                first = run_cli(home, ["status", "--session", "c1", "--json"])
                self.assertEqual(first.returncode, 0, first.stderr)
                self.assertEqual(first.stderr, b"")
                self.assertEqual(single_json(first.stdout), response)
                second = run_cli(home, ["--json", "status", "--session", "c1"])
                self.assertEqual(second.returncode, 0, second.stderr)
                self.assertEqual(single_json(second.stdout), response)
                self.assertEqual(len(server.requests), 2)
                ids = []
                for index, request in enumerate(server.requests):
                    self.assertEqual(set(request), {
                        "version", "instance_id", "request_id", "op", "args",
                    })
                    self.assertEqual(request["version"], 1)
                    self.assertEqual(request["instance_id"], "a" * 32)
                    self.assertRegex(request["request_id"], r"^[a-f0-9]{32}$")
                    ids.append(request["request_id"])
                    self.assertEqual(request["op"], "status")
                    self.assertEqual(request["args"], {"conversation_id": "c1"})
                self.assertNotEqual(ids[0], ids[1])

                human = run_cli(home, ["status", "--session", "c1"])
                self.assertEqual(human.returncode, 0, human.stderr)
                text = human.stdout.decode("utf-8")
                self.assertIn("conversation_id: c1", text)
                self.assertIn("project_id: p1", text)
                self.assertIn("environment_id: default", text)
                self.assertIn("activity: unknown", text)
                self.assertIn("active_task_id: none", text)
                self.assertIn("warnings: transcript_unreadable", text)

    def test_unimplemented_commands_send_validated_requests(self):
        prompt = "第一行\n  第二行😀  "
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            error = {
                "version": 1, "ok": False,
                "error": {"code": "not_implemented", "message": "当前阶段尚未实现该操作。"},
            }
            with MockControlServer(home, responder=lambda request: error) as server:
                cases = [
                    (["projects", "--json"], b"", "projects", {"page_size": 20}),
                    (["projects", "--project", "p1", "--page-size", "5",
                      "--cursor", "tok", "--json"], b"", "projects",
                     {"page_size": 5, "project_id": "p1", "cursor": "tok"}),
                    (["sessions", "--project", "p1", "--json"], b"", "sessions",
                     {"project_id": "p1", "page_size": 20}),
                    (["start", "--project", "p1", "--environment", "w1",
                      "--title", "标题", "--model", "neon-high", "--stdin", "--json"],
                     prompt.encode("utf-8"), "start",
                     {"project_id": "p1", "prompt": prompt, "environment_id": "w1",
                      "title": "标题", "model": "gemini-4-neon-high"}),
                    (["start", "--project", "p1", "--stdin", "--json"],
                     prompt.encode("utf-8"), "start",
                     {"project_id": "p1", "prompt": prompt}),
                    (["send", "--session", "c1", "--expect-project", "p1",
                      "--expect-environment", "default", "--model", "neon-xhigh",
                      "--stdin", "--json"], prompt.encode("utf-8"), "send",
                     {"conversation_id": "c1", "prompt": prompt,
                      "expected_project_id": "p1", "expected_environment_id": None,
                      "model": "gemini-4-neon-xhigh"}),
                    (["send", "--session", "c1", "--expect-environment", "w1",
                      "--stdin", "--json"], prompt.encode("utf-8"), "send",
                     {"conversation_id": "c1", "prompt": prompt,
                      "expected_environment_id": "w1"}),
                    (["send", "--session", "c1", "--stdin", "--json"],
                     prompt.encode("utf-8"), "send",
                     {"conversation_id": "c1", "prompt": prompt}),
                    (["wait", TASK_ID, "--json"], b"", "wait",
                     {"task_id": TASK_ID, "timeout_seconds": 30}),
                    (["wait", TASK_ID, "--timeout", "0", "--json"], b"", "wait",
                     {"task_id": TASK_ID, "timeout_seconds": 0}),
                    (["status", TASK_ID, "--json"], b"", "status",
                     {"task_id": TASK_ID, "offset": 0, "limit": 4096}),
                    (["status", TASK_ID, "--offset", "5", "--limit", "10", "--json"],
                     b"", "status",
                     {"task_id": TASK_ID, "offset": 5, "limit": 10}),
                ]
                for args, stdin, op, expected_args in cases:
                    with self.subTest(args=args):
                        result = run_cli(home, args, stdin=stdin)
                        self.assertEqual(result.returncode, 3, result.stderr)
                        payload = single_json(result.stdout)
                        self.assertIs(payload["ok"], False)
                        self.assertEqual(payload["error"]["code"], "not_implemented")
                        request = server.requests[-1]
                        self.assertEqual(request["op"], op)
                        self.assertEqual(request["args"], expected_args)
                self.assertEqual(len(server.requests), len(cases))

    def test_transport_and_protocol_errors_exit4_or_3(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            result = run_cli(home, ["status", "--session", "c1", "--json"])
            self.assertEqual(result.returncode, 4, result.stderr)
            self.assertEqual(single_json(result.stdout)["error"]["code"], "unavailable")
            self.assertFalse((home / ".agy-bridge").exists())

        scenarios = [
            ({"handshake": {"version": 2, "instance_id": "a" * 32}}, 4, "protocol_mismatch"),
            ({"handshake": b"not json\n"}, 4, "protocol_mismatch"),
            ({"close_without_handshake": True}, 4, "transport_error"),
            ({"drop_response": True}, 4, "transport_error"),
            ({"raw_response": b"secret-token\n"}, 4, "protocol_mismatch"),
            ({"raw_response": {"version": 2, "ok": True, "data": {}}}, 4, "protocol_mismatch"),
            ({"raw_response": {"version": 1, "ok": True}}, 4, "protocol_mismatch"),
            ({"raw_response": {"version": 1, "ok": "true", "data": {}}}, 4, "protocol_mismatch"),
            ({"raw_response": {"version": 1, "ok": False, "error": {}}}, 4, "protocol_mismatch"),
            ({"responder": lambda r: {"version": 1, "ok": False, "error": {
                "code": "upstream_unavailable", "message": "上游服务不可用，请检查 App 和插件状态。"}}},
             4, "upstream_unavailable"),
            ({"responder": lambda r: {"version": 1, "ok": False, "error": {
                "code": "permission_denied", "message": "权限不足。"}}}, 4, "permission_denied"),
            ({"responder": lambda r: {"version": 1, "ok": False, "error": {
                "code": "not_implemented", "message": "当前阶段尚未实现该操作。"}}},
             3, "not_implemented"),
            ({"responder": lambda r: {"version": 1, "ok": False, "error": {
                "code": "target_unavailable", "message": "目标会话不存在或不可用。"}}},
             3, "target_unavailable"),
        ]
        for index, (kwargs, exit_code, code) in enumerate(scenarios):
            with self.subTest(index=index, code=code), tempfile.TemporaryDirectory() as td:
                home = Path(td)
                with MockControlServer(home, **kwargs):
                    result = run_cli(home, ["status", "--session", "c1", "--json"])
                    self.assertEqual(result.returncode, exit_code, result.stderr)
                    payload = single_json(result.stdout)
                    self.assertIs(payload["ok"], False)
                    self.assertEqual(payload["error"]["code"], code)
                    self.assertNotIn(b"Traceback", result.stderr)
                    self.assertNotIn(b"Traceback", result.stdout)
                    self.assertNotIn(b"secret-token", result.stdout)

    def test_dispatch_disconnect_returns_preallocated_task_id(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with MockControlServer(home, drop_response=True) as server:
                for command, args, stdin in [
                    ("start", ["start", "--project", "p1", "--stdin", "--json"], b"x"),
                    ("send", ["send", "--session", "c1", "--stdin", "--json"], b"y"),
                ]:
                    before = len(server.requests)
                    result = run_cli(home, args, stdin=stdin)
                    self.assertEqual(result.returncode, 4, result.stderr)
                    payload = single_json(result.stdout)
                    self.assertEqual(payload["error"]["code"], "transport_error")
                    self.assertEqual(payload["error"]["delivery"], "unknown")
                    self.assertEqual(len(server.requests), before + 1)
                    request = server.requests[-1]
                    self.assertEqual(payload["error"]["task_id"],
                                     "a" * 32 + "." + request["request_id"])
                    self.assertNotIn(b"Traceback", result.stderr)
                self.assertEqual(len(server.requests), 2)

    def test_timeout_covers_agentapi_and_leading_dash_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertGreater(cli.RESPONSE_TIMEOUT, 24.0)
            self.assertGreater(cli._response_timeout("wait", {"timeout_seconds": 120}),
                               120.0)
            self.assertEqual(cli._response_timeout("status", {"task_id": TASK_ID}),
                             cli.RESPONSE_TIMEOUT)

            class RecordingSocket:
                def __init__(self):
                    self.timeouts = []
                    self.calls = 0

                def settimeout(self, value):
                    self.timeouts.append(value)

                def sendall(self, data):
                    pass

                def recv(self, size):
                    self.calls += 1
                    if self.calls == 1:
                        return ipc.encode_frame({"version": 1, "instance_id": "a" * 32})
                    return ipc.encode_frame({"version": 1, "ok": True, "data": {}})

            sock = RecordingSocket()
            cli._validate_request(sock, "wait", {
                "task_id": TASK_ID, "timeout_seconds": 120})
            self.assertGreater(sock.timeouts[-1], 120.0)

            result = run_cli(home, ["send", "--session", "c1", "--stdin", "--json"],
                             stdin=b"-model")
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertEqual(single_json(result.stdout)["error"]["code"], "invalid_argument")
            self.assertFalse((home / ".agy-bridge").exists())

    def test_business_error_extra_fields_are_preserved(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            error = {
                "version": 1, "ok": False,
                "error": {
                    "code": "binding_conflict",
                    "message": "目标会话已被其他任务占用。",
                    "task_id": TASK_ID, "conversation_id": "c1",
                },
            }
            with MockControlServer(home, responder=lambda request: error):
                result = run_cli(home, ["start", "--project", "p1", "--stdin", "--json"],
                                 stdin=b"x")
            self.assertEqual(result.returncode, 3, result.stderr)
            payload = single_json(result.stdout)
            self.assertEqual(payload["error"], error["error"])

    def test_keyboard_interrupt_during_dispatch_prints_task_id(self):
        class InterruptingSocket:
            def __init__(self):
                self.sent = []
                self.calls = 0

            def settimeout(self, value):
                pass

            def sendall(self, data):
                self.sent.append(data)

            def recv(self, size):
                self.calls += 1
                if self.calls == 1:
                    return ipc.encode_frame({"version": 1, "instance_id": "a" * 32})
                raise KeyboardInterrupt

        sock = InterruptingSocket()
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            with self.assertRaises(KeyboardInterrupt):
                cli._validate_request(sock, "start", {"project_id": "p1", "prompt": "x"})
        request = ipc.parse_json_object(sock.sent[0].rstrip(b"\n"))
        self.assertIn(f"task_id={'a' * 32}.{request['request_id']}", stderr.getvalue())
        self.assertIn("delivery=unknown", stderr.getvalue())

    def test_keyboard_interrupt_returns_130(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home), mock.patch.object(
                cli, "_call", side_effect=KeyboardInterrupt
            ):
                self.assertEqual(cli.main(["status", "--session", "c1", "--json"]), 130)


if __name__ == "__main__":
    unittest.main()
