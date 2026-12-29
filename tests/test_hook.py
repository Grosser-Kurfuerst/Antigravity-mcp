import asyncio
import io
import json
import os
import re
import secrets
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from helpers import (
    MockControlServer,
    StopCollector,
    ensure_runtime_dir,
    isolated_env,
    run_hook,
)

import hook
import ipc
from observation.decision import Activity, EVENT_GAP
from observation.observer import StopInbox


def stop_payload(cid="c1", fully_idle=False, reason="NO_TOOL_CALL",
                 root=None, **extra) -> bytes:
    data = {
        "hookEventName": "Stop",
        "conversationId": cid,
        "fullyIdle": fully_idle,
        "terminationReason": reason,
    }
    if root is not None:
        data["rootConversationId"] = root
    data.update(extra)
    return json.dumps(data, ensure_ascii=False).encode("utf-8")


class HookProcessTests(unittest.TestCase):
    def assert_delivered_frame(self, frame: dict, cid="c1", root="",
                               fully_idle=False, reason="NO_TOOL_CALL"):
        self.assertEqual(set(frame), {
            "conversation", "root", "fully_idle", "reason", "started_ns", "event_id",
        })
        self.assertEqual(frame["conversation"], cid)
        self.assertEqual(frame["root"], root)
        self.assertIs(frame["fully_idle"], fully_idle)
        self.assertEqual(frame["reason"], reason)
        self.assertIs(type(frame["started_ns"]), int)
        self.assertGreater(frame["started_ns"], 0)
        self.assertLessEqual(frame["started_ns"], time.monotonic_ns() + 1_000_000)
        self.assertRegex(frame["event_id"], r"^[a-f0-9]{32}$")

    def test_manifest_command_delivers_whitelist_fields(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with StopCollector(home) as collector:
                result = run_hook(home, stop_payload(
                    fully_idle=False,
                    lastUserInput="不得转发的秘密",
                    transcriptPath="/tmp/should-not-leak",
                ))
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, b"{}\n")
                self.assertEqual(result.stderr, b"")
                frame = collector.get(timeout=1.0)
                self.assert_delivered_frame(frame)

                result2 = run_hook(home, stop_payload(
                    root="c1", fully_idle=True, reason="USER_CANCELED"
                ))
                self.assertEqual(result2.returncode, 0, result2.stderr)
                self.assertEqual(result2.stdout, b"{}\n")
                frame2 = collector.get(timeout=1.0)
                self.assert_delivered_frame(
                    frame2, root="c1", fully_idle=True, reason="USER_CANCELED"
                )
                self.assertNotEqual(frame["event_id"], frame2["event_id"])

    def test_invalid_events_dropped_without_echo(self):
        valid_cases = [
            b"",
            b"not json",
            b"[]",
            b'{"a":1,"a":2}',
            stop_payload(extra_field="x").replace(b'"hookEventName": "Stop"', b'"hookEventName": "Start"'),
            stop_payload(cid=""),
            stop_payload(cid="bad/id"),
            stop_payload(cid="c" * 129),
            stop_payload(fully_idle=0),
            stop_payload(fully_idle=1),
            stop_payload(fully_idle="true"),
            stop_payload(reason="no_tool_call"),
            stop_payload(reason=""),
            stop_payload(reason="A" * 65),
            stop_payload(root="c2"),
            json.dumps({
                "hookEventName": "Stop", "conversationId": "c1",
                "fullyIdle": True, "terminationReason": "NO_TOOL_CALL",
                "rootConversationId": 123,
            }).encode(),
            json.dumps({"hookEventName": "Stop", "conversationId": "c1",
                        "fullyIdle": True}).encode(),
        ]
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with StopCollector(home) as collector:
                for payload in valid_cases:
                    with self.subTest(payload=payload[:60]):
                        result = run_hook(home, payload)
                        self.assertEqual(result.returncode, 0)
                        self.assertEqual(result.stdout, b"{}\n")
                        self.assertEqual(result.stderr, b"")
                        self.assertTrue(collector.empty(0.05))

                oversized = (
                    b'{"hookEventName":"Stop","conversationId":"c1",'
                    b'"fullyIdle":true,"terminationReason":"NO_TOOL_CALL","pad":"'
                    + b"a" * (1024 * 1024) + b'"}'
                )
                self.assertGreater(len(oversized), 1024 * 1024)
                result = run_hook(home, oversized)
                self.assertEqual(result.returncode, 0)
                self.assertEqual(result.stdout, b"{}\n")
                self.assertEqual(result.stderr, b"")
                self.assertTrue(collector.empty(0.2))

    def test_no_listener_and_documented_failures_do_not_create_files(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            result = run_hook(home, stop_payload())
            self.assertEqual(result.returncode, 0)
            self.assertEqual(result.stdout, b"{}\n")
            self.assertEqual(result.stderr, b"")
            self.assertFalse((home / ".agy-bridge").exists())

            ensure_runtime_dir(home)
            result = run_hook(home, stop_payload())
            self.assertEqual(result.returncode, 0)
            self.assertEqual(result.stdout, b"{}\n")
            self.assertFalse((home / ".agy-bridge" / "stop.sock").exists())

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with MockControlServer(home) as control, StopCollector(home) as collector:
                result = run_hook(home, stop_payload())
                self.assertEqual(result.returncode, 0)
                self.assertEqual(result.stdout, b"{}\n")
                collector.get(timeout=1.0)
                self.assertEqual(control.requests, [])

    def test_timeout_and_error_do_not_retry(self):
        payload = stop_payload()
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                fake_stdin = type("Stdin", (), {"buffer": io.BytesIO(payload)})()
                out = io.StringIO()
                with mock.patch.object(sys, "stdin", fake_stdin), redirect_stdout(out), \
                        mock.patch.object(hook, "connect", side_effect=ipc.IpcError(
                            "transport_error", "timeout")) as connect_mock:
                    hook.notify(time.monotonic_ns())
                self.assertEqual(out.getvalue(), "{}\n")
                self.assertEqual(connect_mock.call_count, 1)

                fake_stdin = type("Stdin", (), {"buffer": io.BytesIO(payload)})()
                out = io.StringIO()
                fake_sock = mock.MagicMock()
                fake_ctx = mock.MagicMock()
                fake_ctx.__enter__.return_value = fake_sock
                fake_ctx.__exit__.return_value = False
                with mock.patch.object(sys, "stdin", fake_stdin), redirect_stdout(out), \
                        mock.patch.object(hook, "connect", return_value=fake_ctx), \
                        mock.patch.object(hook, "send_frame", side_effect=ipc.IpcError(
                            "transport_error", "timeout")) as send_mock:
                    hook.notify(time.monotonic_ns())
                self.assertEqual(out.getvalue(), "{}\n")
                self.assertEqual(send_mock.call_count, 1)

    def test_malicious_path_never_opened(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            fifo = home / "blocking-transcript.fifo"
            os.mkfifo(fifo)
            with StopCollector(home) as collector:
                start = time.monotonic()
                result = run_hook(home, stop_payload(
                    fully_idle=True,
                    transcriptPath=str(fifo),
                    lastUserInput="secret-marker",
                ), timeout=2.0)
                elapsed = time.monotonic() - start
                self.assertEqual(result.returncode, 0)
                self.assertEqual(result.stdout, b"{}\n")
                self.assertLess(elapsed, 1.5)
                frame = collector.get(timeout=1.0)
                self.assert_delivered_frame(frame, fully_idle=True)
                encoded = json.dumps(frame)
                self.assertNotIn("secret-marker", encoded)
                self.assertNotIn(str(fifo), encoded)


class StopInboxTests(unittest.IsolatedAsyncioTestCase):
    def make_stop(self, started, *, cid="c1", fully_idle=False,
                  reason="NO_TOOL_CALL", event_id=None, root=""):
        return hook.Stop(cid, root, fully_idle, reason, started,
                         event_id or secrets.token_hex(16))

    async def test_fifo_order_dedup_window_and_child(self):
        inbox = StopInbox("c1", started_ns=100, clock=lambda: 10**9)
        first = self.make_stop(200, fully_idle=False, reason="NO_TOOL_CALL")
        second = self.make_stop(300, fully_idle=False, reason="USER_CANCELED")
        third = self.make_stop(400, fully_idle=True, reason="NO_TOOL_CALL")
        self.assertTrue(inbox.receive(first))
        self.assertTrue(inbox.receive(second))
        self.assertTrue(inbox.receive(third))
        self.assertFalse(inbox.receive(first))
        self.assertFalse(inbox.receive(self.make_stop(500, cid="c2", fully_idle=True)))
        self.assertFalse(inbox.receive(self.make_stop(100)))
        self.assertFalse(inbox.receive(self.make_stop(10**9 + 10)))
        self.assertEqual(await inbox.next_activity(), Activity(False, "NO_TOOL_CALL"))
        self.assertEqual(await inbox.next_activity(), Activity(False, "USER_CANCELED"))
        self.assertEqual(await inbox.next_activity(), Activity(True, "NO_TOOL_CALL"))

    async def test_clock_regression_and_equal_time_are_explicit_gap(self):
        inbox = StopInbox("c1", started_ns=1, clock=lambda: 10**9)
        self.assertTrue(inbox.receive(self.make_stop(200, fully_idle=True)))
        self.assertFalse(inbox.receive(self.make_stop(100, fully_idle=False)))
        self.assertEqual(await inbox.next_activity(), Activity(False, EVENT_GAP))
        self.assertTrue(inbox.receive(self.make_stop(300, fully_idle=True)))
        self.assertEqual(await inbox.next_activity(), Activity(True, "NO_TOOL_CALL"))

        equal = StopInbox("c1", started_ns=1, clock=lambda: 10**9)
        self.assertTrue(equal.receive(self.make_stop(200, fully_idle=True)))
        self.assertFalse(equal.receive(self.make_stop(200, fully_idle=False)))
        self.assertEqual(await equal.next_activity(), Activity(False, EVENT_GAP))

    async def test_pending_overflow_reports_gap_not_last_true(self):
        inbox = StopInbox("c1", started_ns=1, clock=lambda: 10**9)
        for index in range(64):
            self.assertTrue(inbox.receive(self.make_stop(100 + index, fully_idle=False)))
        self.assertFalse(inbox.receive(self.make_stop(200, fully_idle=True)))
        self.assertEqual(await inbox.next_activity(), Activity(False, EVENT_GAP))
        self.assertTrue(inbox.receive(self.make_stop(300, fully_idle=True)))
        self.assertEqual(await inbox.next_activity(), Activity(True, "NO_TOOL_CALL"))

    async def test_seen_id_limit(self):
        inbox = StopInbox("c1", started_ns=1, clock=lambda: 10**9)
        for index in range(1024):
            event = self.make_stop(10 + index, event_id=f"{index:032x}")
            self.assertTrue(inbox.receive(event))
            await inbox.next_activity()
        overflow = self.make_stop(2000, event_id=f"{1024:032x}", fully_idle=True)
        self.assertFalse(inbox.receive(overflow))
        self.assertEqual(await inbox.next_activity(), Activity(False, EVENT_GAP))

    async def test_cancelled_wait_does_not_clear_events(self):
        inbox = StopInbox("c1", started_ns=1, clock=lambda: 10**9)
        waiter = asyncio.create_task(inbox.next_activity())
        await asyncio.sleep(0)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        first = self.make_stop(100, fully_idle=False)
        second = self.make_stop(200, fully_idle=True)
        self.assertTrue(inbox.receive(first))
        self.assertTrue(inbox.receive(second))
        self.assertEqual(await inbox.next_activity(), Activity(False, "NO_TOOL_CALL"))
        self.assertEqual(await inbox.next_activity(), Activity(True, "NO_TOOL_CALL"))


if __name__ == "__main__":
    unittest.main()
