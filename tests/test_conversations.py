import asyncio
import copy
import json
import os
import shutil
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from helpers import MockUpstream, isolated_env, make_env, write_capabilities

from upstream import conversations


def base_conversation() -> dict:
    return {
        "id": "c1",
        "metadata": {"projectId": "p1"},
        "annotations": {"title": "测试会话"},
        "state": {"runState": "RUN_STATE_IDLE"},
    }


class ConversationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.home = Path(self._tmp.name)
        self._saved_env = os.environ.copy()
        os.environ.clear()
        os.environ.update(make_env(self.home))
        write_capabilities(self.home)
        self.upstream = MockUpstream()
        self.upstream.start()
        os.environ["ANTIGRAVITY_LS_ADDRESS"] = self.upstream.address
        os.environ["ANTIGRAVITY_CSRF_TOKEN"] = "fake-token"

    def tearDown(self):
        self.upstream.stop()
        os.environ.clear()
        os.environ.update(self._saved_env)
        self._tmp.cleanup()

    def respond(self, payload=None, *, status=200, headers=None, raw=None):
        if raw is not None:
            body = raw
        else:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")

        def responder(method, path, hdrs, req_body):
            return status, headers or {"Content-Type": "application/json"}, body

        self.upstream.responder = responder

    def reset_capabilities(self):
        shutil.rmtree(self.home / ".gemini", ignore_errors=True)
        write_capabilities(self.home)

    async def test_request_headers_body_and_wrapped_response(self):
        self.respond({"conversation": base_conversation()})
        conversation = await conversations.get("c1")
        self.assertEqual(conversation.conversation_id, "c1")
        self.assertEqual(conversation.project_id, "p1")
        self.assertIsNone(conversation.environment_id)
        self.assertEqual(conversation.run_state, "RUN_STATE_IDLE")
        self.assertEqual(conversation.activity, "unknown")
        self.assertEqual(conversation.warnings, ())
        self.assertEqual(conversation.status_data(), {
            "conversation_id": "c1",
            "project_id": "p1",
            "environment_id": None,
            "run_state": "RUN_STATE_IDLE",
            "activity": "unknown",
            "active_task_id": None,
        })
        self.assertEqual(len(self.upstream.requests), 1)
        request = self.upstream.requests[0]
        self.assertEqual(request["method"], "POST")
        self.assertEqual(request["path"], "/product.v1.ConversationService/GetConversation")
        self.assertEqual(request["headers"]["content-type"], "application/json")
        self.assertEqual(request["headers"]["connect-protocol-version"], "1")
        self.assertEqual(request["headers"]["x-antigravity-csrf-token"], "fake-token")
        self.assertEqual(request["body"], b'{"conversationId":"c1"}')

    async def test_bare_response_and_state_mapping(self):
        self.respond(base_conversation())
        conversation = await conversations.get("c1")
        self.assertEqual(conversation.project_id, "p1")
        self.assertEqual(conversation.warnings, ())

        cases = [
            ({"id": "c1", "metadata": {"projectId": "p1"}}, None, "unknown"),
            ({"id": "c1", "metadata": {"projectId": "p1"}, "state": {}}, None, "unknown"),
            ({"id": "c1", "metadata": {"projectId": "p1"},
              "state": {"runState": "RUN_STATE_RUNNING"}}, "RUN_STATE_RUNNING", "busy"),
            ({"id": "c1", "metadata": {"projectId": "p1"},
              "state": {"runState": "RUN_STATE_CANCELLING"}}, "RUN_STATE_CANCELLING", "busy"),
            ({"id": "c1", "metadata": {"projectId": "p1"},
              "state": {"runState": "RUN_STATE_IDLE"}}, "RUN_STATE_IDLE", "unknown"),
            ({"id": "c1", "metadata": {"projectId": "p1"},
              "state": {"runState": "RUN_STATE_NEW"}}, "RUN_STATE_NEW", "unknown"),
        ]
        for body, run_state, activity in cases:
            self.respond(body)
            conversation = await conversations.get("c1")
            self.assertEqual(conversation.run_state, run_state)
            self.assertEqual(conversation.activity, activity)

    async def test_environment_and_target_validation(self):
        for environment, expected in [("w1", "w1"), ("", None)]:
            body = base_conversation()
            body["metadata"]["environmentId"] = environment
            self.respond(body)
            conversation = await conversations.get("c1")
            self.assertEqual(conversation.environment_id, expected)

        invalid_cases = [
            ("id mismatch", lambda c: c.__setitem__("id", "c2"), "target_unavailable"),
            ("metadata missing", lambda c: c.pop("metadata"), "target_unverified"),
            ("metadata wrong type", lambda c: c.__setitem__("metadata", []), "target_unverified"),
            ("project missing", lambda c: c["metadata"].pop("projectId"), "target_unverified"),
            ("project empty", lambda c: c["metadata"].__setitem__("projectId", ""), "target_unverified"),
            ("project wrong type", lambda c: c["metadata"].__setitem__("projectId", 1), "target_unverified"),
            ("project invalid", lambda c: c["metadata"].__setitem__("projectId", "a/b"), "target_unverified"),
            ("parent nonempty", lambda c: c["metadata"].__setitem__("parentConversationId", "p"), "target_unavailable"),
            ("parent wrong type", lambda c: c["metadata"].__setitem__("parentConversationId", 1), "target_unverified"),
            ("root other", lambda c: c["metadata"].__setitem__("rootConversationId", "c2"), "target_unavailable"),
            ("root wrong type", lambda c: c["metadata"].__setitem__("rootConversationId", 1), "target_unverified"),
            ("env wrong type", lambda c: c["metadata"].__setitem__("environmentId", 1), "target_unverified"),
            ("env invalid", lambda c: c["metadata"].__setitem__("environmentId", "a/b"), "target_unverified"),
            ("annotations wrong type", lambda c: c.__setitem__("annotations", None), "target_unverified"),
            ("archived", lambda c: c["annotations"].__setitem__("archived", True), "target_unavailable"),
            ("archived wrong type", lambda c: c["annotations"].__setitem__("archived", 1), "target_unverified"),
        ]
        for name, mutate, code in invalid_cases:
            with self.subTest(name=name):
                body = base_conversation()
                mutate(body)
                self.respond({"conversation": body})
                with self.assertRaises(conversations.ConversationError) as ctx:
                    await conversations.get("c1")
                self.assertEqual(ctx.exception.code, code)
                self.assertNotIn("fake-token", ctx.exception.message)

        self.respond({"conversation": base_conversation()})
        with self.assertRaises(conversations.ConversationError) as ctx:
            await conversations.get("../c1")
        self.assertEqual(ctx.exception.code, "target_unavailable")

    def test_address_parsing(self):
        self.assertEqual(conversations.parse_address("127.0.0.1:1234", "t"), ("127.0.0.1", 1234, "t"))
        self.assertEqual(conversations.parse_address("localhost:80", "t"), ("127.0.0.1", 80, "t"))
        self.assertEqual(conversations.parse_address("[::1]:65535", "t"), ("::1", 65535, "t"))
        invalid_addresses = [
            "http://127.0.0.1:1234", "0.0.0.0:1234", "example.com:1234",
            "127.0.0.1", "127.0.0.1:", ":1234", "127.0.0.1:0", "127.0.0.1:65536",
            "127.0.0.1:80/path", "127.0.0.1:080", " 127.0.0.1:80", "::1:80",
            "127.0.0.1:80\n",
        ]
        for address in invalid_addresses:
            with self.subTest(address=address):
                with self.assertRaises(conversations.ConversationError) as ctx:
                    conversations.parse_address(address, "t")
                self.assertEqual(ctx.exception.code, "upstream_unavailable")
        for token in ["", "bad\ntoken", "bad\x00token", 1]:
            with self.subTest(token=token):
                with self.assertRaises(conversations.ConversationError):
                    conversations.parse_address("127.0.0.1:80", token)

    async def test_missing_or_invalid_runtime_credentials(self):
        self.respond({"conversation": base_conversation()})
        for key in ("ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN"):
            os.environ.pop(key, None)
            with self.subTest(missing=key):
                with self.assertRaises(conversations.ConversationError) as ctx:
                    await conversations.get("c1")
                self.assertEqual(ctx.exception.code, "upstream_unavailable")
                self.assertEqual(self.upstream.requests, [])
            os.environ[key] = (
                self.upstream.address if key == "ANTIGRAVITY_LS_ADDRESS" else "fake-token"
            )
        os.environ["ANTIGRAVITY_LS_ADDRESS"] = f"http://127.0.0.1:{self.upstream.port}"
        with self.assertRaises(conversations.ConversationError):
            await conversations.get("c1")
        self.assertEqual(self.upstream.requests, [])

    async def test_localhost_connects_to_loopback(self):
        self.respond({"conversation": base_conversation()})
        os.environ["ANTIGRAVITY_LS_ADDRESS"] = f"localhost:{self.upstream.port}"
        conversation = await conversations.get("c1")
        self.assertEqual(conversation.project_id, "p1")
        self.assertEqual(len(self.upstream.requests), 1)

    async def test_http_errors_malformed_redirect_and_limit(self):
        for status in (404, 500, 302):
            self.respond(raw=b'{"error":"fake-token secret"}', status=status)
            with self.subTest(status=status):
                with self.assertRaises(conversations.ConversationError) as ctx:
                    await conversations.get("c1")
                self.assertEqual(ctx.exception.code, "upstream_unavailable")
                self.assertEqual(ctx.exception.message, conversations.UPSTREAM_MESSAGE)
                self.assertNotIn("secret", ctx.exception.message)
                self.assertNotIn("fake-token", ctx.exception.message)

        for raw in (b"not json", b"[]", b'{"conversation":null}'):
            self.respond(raw=raw, status=200)
            with self.subTest(raw=raw):
                with self.assertRaises(conversations.ConversationError) as ctx:
                    await conversations.get("c1")
                self.assertEqual(ctx.exception.code, "upstream_unavailable")
                self.assertEqual(ctx.exception.message, conversations.UPSTREAM_MESSAGE)

        self.respond({"conversation": base_conversation()})
        with mock.patch.object(conversations, "MAX_RESPONSE_BYTES", 16):
            with self.assertRaises(conversations.ConversationError) as ctx:
                await conversations.get("c1")
            self.assertEqual(ctx.exception.code, "upstream_unavailable")

        with MockUpstream() as second:
            self.respond(
                raw=b"redirect", status=302,
                headers={"Location": f"http://127.0.0.1:{second.port}/elsewhere"},
            )
            with self.assertRaises(conversations.ConversationError) as ctx:
                await conversations.get("c1")
            self.assertEqual(ctx.exception.code, "upstream_unavailable")
            self.assertEqual(second.requests, [])
            os.environ["HTTP_PROXY"] = f"http://127.0.0.1:{second.port}"
            self.respond({"conversation": base_conversation()})
            await conversations.get("c1")
            self.assertEqual(second.requests, [])

        before = len(self.upstream.requests)
        with self.assertRaises(conversations.ConversationError) as ctx:
            conversations.post("DeleteConversation", {"x": 1})
        self.assertEqual(ctx.exception.code, "invalid_request")
        self.assertEqual(len(self.upstream.requests), before)

    async def test_timeout_is_fixed_error(self):
        def slow(*args):
            time.sleep(0.25)
            return 200, {"Content-Type": "application/json"}, json.dumps(
                {"conversation": base_conversation()}
            ).encode()

        self.upstream.responder = slow
        with mock.patch.object(conversations, "READ_TIMEOUT", 0.1):
            start = time.monotonic()
            with self.assertRaises(conversations.ConversationError) as ctx:
                await conversations.get("c1")
            elapsed = time.monotonic() - start
        self.assertEqual(ctx.exception.code, "upstream_unavailable")
        self.assertEqual(ctx.exception.message, conversations.UPSTREAM_MESSAGE)
        self.assertLess(elapsed, 2.0)

    async def test_capability_warnings_reject_unsafe_files(self):
        self.respond({"conversation": base_conversation()})
        self.assertEqual((await conversations.get("c1")).warnings, ())

        self.reset_capabilities()
        shutil.rmtree(self.home / ".gemini" / "config" / "projects")
        self.assertEqual(
            (await conversations.get("c1")).warnings,
            ("project_config_unreadable",),
        )

        self.reset_capabilities()
        (self.home / ".gemini" / "config" / "projects" / "bridge-test.json").write_text(
            "{broken", encoding="utf-8"
        )
        self.assertEqual(
            (await conversations.get("c1")).warnings,
            ("project_config_unreadable",),
        )

        self.reset_capabilities()
        target = self.home / "outside-config.json"
        target.write_text('{"id":"p1"}', encoding="utf-8")
        config = self.home / ".gemini" / "config" / "projects" / "bridge-test.json"
        config.unlink()
        os.symlink(target, config)
        self.assertEqual(
            (await conversations.get("c1")).warnings,
            ("project_config_unreadable",),
        )

        self.reset_capabilities()
        projects = self.home / ".gemini" / "config" / "projects"
        real = self.home / ".gemini" / "config" / "real-projects"
        projects.rename(real)
        os.symlink(real, projects)
        self.assertEqual(
            (await conversations.get("c1")).warnings,
            ("project_config_unreadable",),
        )

        self.reset_capabilities()
        logs = self.home / ".gemini" / "antigravity" / "brain" / "c1" / ".system_generated" / "logs"
        (logs / "transcript.jsonl").unlink()
        self.assertEqual(
            (await conversations.get("c1")).warnings,
            ("transcript_unreadable",),
        )

        self.reset_capabilities()
        outside = self.home / "outside-transcript.jsonl"
        outside.write_text('{"step_index":0}\n', encoding="utf-8")
        transcript = logs / "transcript.jsonl"
        transcript.unlink()
        os.symlink(outside, transcript)
        self.assertEqual(
            (await conversations.get("c1")).warnings,
            ("transcript_unreadable",),
        )

        self.reset_capabilities()
        (logs / "transcript_full.jsonl").unlink()
        self.assertEqual(
            (await conversations.get("c1")).warnings,
            ("transcript_full_unreadable",),
        )

        self.reset_capabilities()
        (logs / "transcript_full.jsonl").unlink()
        (logs / "transcript_full.jsonl").mkdir()
        self.assertEqual(
            (await conversations.get("c1")).warnings,
            ("transcript_full_unreadable",),
        )

        self.reset_capabilities()
        with mock.patch.object(conversations.os, "getuid", return_value=os.getuid() + 1):
            warnings = (await conversations.get("c1")).warnings
        self.assertEqual(
            warnings,
            ("project_config_unreadable", "transcript_unreadable", "transcript_full_unreadable"),
        )

    async def test_injectable_post(self):
        calls = []

        def fake_post(method, body):
            calls.append((method, body))
            return {"conversation": base_conversation()}

        conversation = await conversations.get("c1", post_fn=fake_post)
        self.assertEqual(calls, [("GetConversation", {"conversationId": "c1"})])
        self.assertEqual(conversation.warnings, ())
        self.assertEqual(self.upstream.requests, [])

        with mock.patch.object(
            conversations, "post",
            side_effect=lambda method, body: {"conversation": base_conversation()},
        ):
            conversation = await conversations.get("c1")
        self.assertEqual(conversation.project_id, "p1")
        self.assertEqual(self.upstream.requests, [])
