import asyncio
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from helpers import (
    ReplayHarness,
    append_full_rows,
    append_main_rows,
    isolated_env,
    make_reply,
    make_user_input,
    write_project_config,
)

import sidecar
from upstream import conversations, targets


def config(pid, name="", environments=None):
    value = {"id": pid, "name": name}
    if environments is not None:
        value["environments"] = {
            "environments": [{"id": env_id, "name": env_name}
                             for env_id, env_name in environments]
        }
    return value


def projects_via_service(**args):
    async def unused(*_args, **_kwargs):
        raise AssertionError("项目分页不应访问上游会话")
    async def call():
        service = targets.TargetService(
            get_conversation=unused, list_conversations=unused,
            store=targets.CursorStore())
        return await service.projects(args)
    return asyncio.run(call())


class TargetCatalogTests(unittest.TestCase):
    def test_projects_listing_sorting_defaults_and_partial(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p2.json", config("p2", "同名"))
            write_project_config(home, "p3.json", config("p3", "同名"))
            write_project_config(home, "p1.json", config("p1", "无会话"))
            write_project_config(home, "p4.json", config("p4", "两环境", [("w2", "二"), ("w1", "一")]))
            write_project_config(home, "broken.json", "{bad")
            with isolated_env(home):
                data = projects_via_service(page_size=20)
            self.assertEqual(data["coverage"], "partial")
            self.assertEqual(data["reason"], "invalid_config")
            self.assertIsNone(data["next_cursor"])
            ids = [item["project_id"] for item in data["items"]]
            self.assertEqual(ids, ["p1", "p2", "p3", "p4"])
            by_id = {item["project_id"]: item for item in data["items"]}
            self.assertEqual(by_id["p1"]["environments"],
                             [{"environment_id": None, "name": "default"}])
            self.assertEqual(by_id["p2"]["name"], "同名")
            self.assertEqual(by_id["p3"]["name"], "同名")
            self.assertEqual(by_id["p4"]["environments"], [
                {"environment_id": None, "name": "default"},
                {"environment_id": "w1", "name": "一"},
                {"environment_id": "w2", "name": "二"},
            ])
            with isolated_env(home):
                self.assertEqual(targets.verify_target("p4", "w2")["project_id"], "p4")
                self.assertEqual(targets.verify_target("p1", None)["project_id"], "p1")
                with self.assertRaises(targets.TargetError) as ctx:
                    targets.verify_target("p4", "missing")
                self.assertEqual(ctx.exception.code, "target_unverified")

    def test_missing_directory_and_conflicting_duplicate_ids(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            with isolated_env(home):
                data = projects_via_service()
            self.assertEqual(data["items"], [])
            self.assertEqual(data["coverage"], "partial")
            self.assertEqual(data["reason"], "config_unavailable")

            write_project_config(home, "a.json", config("dup", "甲"))
            write_project_config(home, "b.json", config("dup", "乙"))
            write_project_config(home, "ok.json", config("ok", "正常"))
            with isolated_env(home):
                data = projects_via_service()
                self.assertEqual([item["project_id"] for item in data["items"]], ["ok"])
                self.assertEqual(data["coverage"], "partial")
                self.assertIn("duplicate_project_id", data["reason"])
                with self.assertRaises(targets.TargetError) as ctx:
                    targets.verify_target("dup", None)
                self.assertEqual(ctx.exception.code, "target_unverified")
                with self.assertRaises(targets.TargetError) as ctx:
                    projects_via_service(project_id="dup")
                self.assertEqual(ctx.exception.code, "target_unverified")


class SessionParsingTests(unittest.IsolatedAsyncioTestCase):
    async def test_list_sessions_body_filters_titles_and_get_fallback(self):
        bodies = []
        raw_response = {
            "conversations": [
                {"id": "c1", "metadata": {"projectId": "p1", "parentConversationId": "",
                                          "environmentId": "w1"},
                 "annotations": {"title": "标题一"}, "state": {"runState": "RUN_STATE_IDLE"}},
                {"id": "child", "metadata": {"projectId": "p1", "parentConversationId": "c1"},
                 "annotations": {}},
                {"id": "arch", "metadata": {"projectId": "p1"},
                 "annotations": {"archived": True}},
                {"id": "other", "metadata": {"projectId": "p2"}, "annotations": {}},
                {"id": "c2", "state": {"runState": "RUN_STATE_IDLE",
                                       "summary": "来自摘要的标题"}},
                {"id": "c3", "metadata": {}},
                {"id": "c4", "metadata": {"projectId": "p1"}},
            ],
            "nextPageToken": "opaque-upstream",
        }

        def fake_post(method, body):
            bodies.append((method, body))
            return raw_response

        async def fake_get(cid):
            if cid == "c2":
                return conversations.Conversation("c2", "p1", "wx", "RUN_STATE_RUNNING", (), "完整标题")
            if cid == "c4":
                return conversations.Conversation("c4", "p1", None, "RUN_STATE_IDLE", ())
            raise conversations.ConversationError("target_unverified", "无法核实。")

        page = await conversations.list_sessions("p1", 20, post_fn=fake_post, get_fn=fake_get)
        self.assertEqual(bodies, [("ListConversations", {
            "projectId": "p1", "parentConversationId": "",
            "includeArchived": False, "pageSize": 20,
        })])
        self.assertEqual(page.next_token, "opaque-upstream")
        self.assertEqual(page.partial_reason, "item_unverified")
        self.assertEqual(page.items, [
            {"conversation_id": "c1", "project_id": "p1", "environment_id": "w1",
             "title": "标题一", "run_state": "RUN_STATE_IDLE"},
            {"conversation_id": "c2", "project_id": "p1", "environment_id": "wx",
             "title": "来自摘要的标题", "run_state": "RUN_STATE_RUNNING"},
            {"conversation_id": "c4", "project_id": "p1", "environment_id": None,
             "title": "", "run_state": None},
        ])

        bodies.clear()
        calls = []

        async def token_get(cid):
            calls.append(cid)
            return conversations.Conversation(cid, "p1", None, "RUN_STATE_IDLE", ())

        page2 = await conversations.list_sessions(
            "p1", 5, "up-token",
            post_fn=lambda method, body: (bodies.append((method, body)) or {"conversations": []}),
            get_fn=token_get,
        )
        self.assertEqual(bodies[0][1], {
            "projectId": "p1", "parentConversationId": "",
            "includeArchived": False, "pageSize": 5, "pageToken": "up-token",
        })
        self.assertEqual(page2.items, [])
        self.assertIsNone(page2.next_token)

    async def test_empty_middle_page_keeps_next_cursor(self):
        bodies = []

        def fake_post(method, body):
            bodies.append(body)
            return {"conversations": [], "nextPageToken": "next-token"}

        page = await conversations.list_sessions("p1", 20, post_fn=fake_post)
        self.assertEqual(page.items, [])
        self.assertEqual(page.next_token, "next-token")


class CursorAndTargetDispatchTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._clock = [1000.0]

    def clock(self):
        return self._clock[0]

    async def test_projects_cursor_misuse_expiry_instance_and_disappear(self):
        scenarios = (
            (
                "project_disappeared",
                ("p3",),
                False,
                (
                    (["p4"], "partial", "project_disappeared", True),
                    (["p5"], "complete", None, False),
                ),
            ),
            (
                "empty_page",
                ("p3", "p4"),
                True,
                (
                    ([], "partial", "invalid_config,project_disappeared", True),
                    (["p5"], "partial", "invalid_config", False),
                ),
            ),
        )
        for label, removed, add_broken, pages in scenarios:
            with self.subTest(scenario=label), tempfile.TemporaryDirectory() as td:
                self._clock[0] = 1000.0
                home = Path(td)
                for index in range(1, 6):
                    write_project_config(home, f"p{index}.json",
                                         config(f"p{index}", f"项目{index}"))
                with isolated_env(home):
                    app = sidecar.Sidecar(instance_id="a" * 32, clock=self.clock)
                    first = await app.dispatch("projects", {"page_size": 2}, "1" * 32)
                    self.assertEqual([item["project_id"] for item in first["items"]],
                                     ["p1", "p2"])
                    token = first["next_cursor"]
                    self.assertIsNotNone(token)
                    self.assertNotIn("p3", json.dumps(first))

                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await app.dispatch("projects", {
                            "page_size": 3, "cursor": token}, "2" * 32)
                    self.assertEqual(ctx.exception.code, "invalid_cursor")
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await app.dispatch("projects", {
                            "project_id": "p1", "page_size": 2,
                            "cursor": token}, "3" * 32)
                    self.assertEqual(ctx.exception.code, "invalid_cursor")
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await app.dispatch("sessions", {
                            "project_id": "p1", "page_size": 2,
                            "cursor": token}, "4" * 32)
                    self.assertEqual(ctx.exception.code, "invalid_cursor")

                    other = sidecar.Sidecar(instance_id="b" * 32, clock=self.clock)
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await other.dispatch("projects", {
                            "page_size": 2, "cursor": token}, "5" * 32)
                    self.assertEqual(ctx.exception.code, "invalid_cursor")

                    self._clock[0] += 601
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await app.dispatch("projects", {
                            "page_size": 2, "cursor": token}, "6" * 32)
                    self.assertEqual(ctx.exception.code, "invalid_cursor")

                    second = await app.dispatch("projects", {"page_size": 2}, "7" * 32)
                    cursor = second["next_cursor"]
                    projects_dir = home / ".gemini" / "config" / "projects"
                    for project_id in removed:
                        (projects_dir / f"{project_id}.json").unlink()
                    if add_broken:
                        write_project_config(home, "p6.json", config("p6", "项目6"))
                        write_project_config(home, "broken.json", "{bad")
                    for index, (ids, coverage, reason, has_next) in enumerate(
                            pages, start=8):
                        page = await app.dispatch("projects", {
                            "page_size": 2, "cursor": cursor}, f"{index:032x}")
                        self.assertEqual(
                            [item["project_id"] for item in page["items"]], ids)
                        self.assertEqual(page["coverage"], coverage)
                        self.assertEqual(page.get("reason"), reason)
                        if has_next:
                            self.assertIsNotNone(page.get("next_cursor"))
                            cursor = page["next_cursor"]
                        else:
                            self.assertIsNone(page.get("next_cursor"))
                    if add_broken:
                        self.assertNotIn("p6", json.dumps(page))

    async def test_sessions_cursor_filtering_empty_page_disappear_and_fallback(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", config("p1", "项目"))
            calls = []
            pages = [
                conversations.ConversationPage([
                    {"conversation_id": "c1", "project_id": "p1", "environment_id": None,
                     "title": "会话一", "run_state": "RUN_STATE_IDLE"},
                ], "up-1", None),
                conversations.ConversationPage([], "up-2", None),
                conversations.ConversationPage([
                    {"conversation_id": "c2", "project_id": "p1", "environment_id": "w1",
                     "title": "", "run_state": None},
                ], None, None),
            ]

            async def fake_list(project_id, page_size, page_token):
                calls.append((project_id, page_size, page_token))
                return pages.pop(0)

            async def fake_get(cid):
                return conversations.Conversation(cid, "p1", None, "RUN_STATE_IDLE", ())

            with isolated_env(home):
                app = sidecar.Sidecar(instance_id="a" * 32, list_conversations=fake_list,
                                      get_conversation=fake_get)
                first = await app.dispatch(
                    "sessions", {"project_id": "p1", "page_size": 1}, "1" * 32)
                self.assertEqual(calls, [("p1", 1, None)])
                self.assertEqual(first["items"][0]["conversation_id"], "c1")
                self.assertEqual(first["coverage"], "complete")
                token = first["next_cursor"]
                self.assertNotEqual(token, "up-1")

                with self.assertRaises(sidecar.SidecarError) as ctx:
                    await app.dispatch(
                        "sessions", {"project_id": "p2", "page_size": 1, "cursor": token}, "2" * 32)
                self.assertEqual(ctx.exception.code, "invalid_cursor")

                second = await app.dispatch(
                    "sessions", {"project_id": "p1", "page_size": 1, "cursor": token}, "3" * 32)
                self.assertEqual(second["items"], [])
                self.assertIsNotNone(second["next_cursor"])
                self.assertEqual(calls[-1], ("p1", 1, "up-1"))

                (home / ".gemini" / "config" / "projects" / "p1.json").unlink()
                third = await app.dispatch(
                    "sessions", {"project_id": "p1", "page_size": 1,
                                 "cursor": second["next_cursor"]}, "4" * 32)
                self.assertEqual(third["coverage"], "partial")
                self.assertEqual(third["reason"], "project_disappeared")
                self.assertEqual(calls[-1], ("p1", 1, "up-2"))

            # 缺少配置时通过会话候选与独立 get 核实项目；空列表不能证明。
            with isolated_env(home):
                fallback_calls = []
                fallback_pages = [
                    conversations.ConversationPage([
                        {"conversation_id": "c9", "project_id": "p9",
                         "environment_id": "w1", "title": "候选",
                         "run_state": "RUN_STATE_IDLE"},
                    ], None, None),
                    conversations.ConversationPage([], None, None),
                ]

                async def fallback_list(project_id, page_size, page_token):
                    fallback_calls.append((project_id, page_size, page_token))
                    return fallback_pages.pop(0)

                async def fallback_get(cid):
                    return conversations.Conversation(cid, "p9", "w1", "RUN_STATE_IDLE", ())

                app2 = sidecar.Sidecar(instance_id="c" * 32,
                                       list_conversations=fallback_list,
                                       get_conversation=fallback_get)
                data = await app2.dispatch("sessions", {"project_id": "p9"}, "5" * 32)
                self.assertEqual(data["items"][0]["conversation_id"], "c9")
                self.assertEqual(fallback_calls[0], ("p9", 20, None))
                with self.assertRaises(sidecar.SidecarError) as ctx:
                    await app2.dispatch("sessions", {"project_id": "p9"}, "6" * 32)
                self.assertEqual(ctx.exception.code, "target_unverified")

    async def test_missing_config_verification_crosses_pages_and_preserves_sessions_page(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            calls = []

            async def fake_list(project_id, page_size, page_token):
                calls.append((project_id, page_size, page_token))
                if page_token is None:
                    return conversations.ConversationPage([], "up-2", "item_unverified")
                if page_token == "up-2":
                    return conversations.ConversationPage([
                        {"conversation_id": "c9", "project_id": "p9",
                         "environment_id": "w1", "title": "候选",
                         "run_state": "RUN_STATE_IDLE"},
                    ], "up-3", None)
                raise AssertionError("unexpected page token")

            async def fake_get(cid):
                return conversations.Conversation(cid, "p9", "w1", "RUN_STATE_IDLE", ())

            with isolated_env(home):
                app = sidecar.Sidecar(instance_id="a" * 32, list_conversations=fake_list,
                                      get_conversation=fake_get)
                first = await app.dispatch(
                    "sessions", {"project_id": "p9", "page_size": 2}, "1" * 32)
                self.assertEqual(first["items"], [])
                self.assertEqual(first["coverage"], "partial")
                self.assertEqual(first["reason"], "item_unverified")
                self.assertIsNotNone(first["next_cursor"])
                self.assertEqual(calls[:2], [("p9", 2, None), ("p9", 2, "up-2")])

                second = await app.dispatch(
                    "sessions", {"project_id": "p9", "page_size": 2,
                                 "cursor": first["next_cursor"]}, "2" * 32)
                self.assertEqual(second["items"][0]["conversation_id"], "c9")
                self.assertEqual(second["coverage"], "complete")
                self.assertIsNotNone(second["next_cursor"])
                self.assertEqual(calls[-1], ("p9", 2, "up-2"))

    async def test_missing_config_verification_loop_guard_and_projects_fallback(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            loop_calls = []

            async def loop_list(project_id, page_size, page_token):
                loop_calls.append((project_id, page_size, page_token))
                return conversations.ConversationPage([], "loop", None)

            async def forbidden_get(cid):
                raise AssertionError("no candidate should be fetched")

            with isolated_env(home):
                app = sidecar.Sidecar(instance_id="a" * 32, list_conversations=loop_list,
                                      get_conversation=forbidden_get)
                with self.assertRaises(sidecar.SidecarError) as ctx:
                    await app.dispatch("sessions", {"project_id": "p9"}, "1" * 32)
                self.assertEqual(ctx.exception.code, "target_unverified")
                self.assertEqual(loop_calls, [("p9", 20, None), ("p9", 20, "loop")])

            fallback_calls = []

            async def fallback_list(project_id, page_size, page_token):
                fallback_calls.append((project_id, page_size, page_token))
                if page_token is None:
                    return conversations.ConversationPage([], "p2", None)
                if page_token == "p2":
                    return conversations.ConversationPage([
                        {"conversation_id": "c9", "project_id": "p9",
                         "environment_id": "w1", "title": "",
                         "run_state": "RUN_STATE_IDLE"},
                    ], None, None)
                raise AssertionError("unexpected page token")

            async def fallback_get(cid):
                return conversations.Conversation(cid, "p9", "w1", "RUN_STATE_IDLE", ())

            with isolated_env(home):
                app2 = sidecar.Sidecar(instance_id="b" * 32,
                                       list_conversations=fallback_list,
                                       get_conversation=fallback_get)
                data = await app2.dispatch("projects", {"project_id": "p9"}, "2" * 32)
                self.assertEqual(data["items"][0]["project_id"], "p9")
                self.assertEqual([env["environment_id"] for env in data["items"][0]["environments"]],
                                 [None, "w1"])
                self.assertEqual(data["coverage"], "partial")
                self.assertEqual(data["reason"], "config_unavailable")
                self.assertEqual(fallback_calls[:2], [("p9", 20, None), ("p9", 20, "p2")])

    async def test_start_missing_config_verifies_explicit_environment_across_pages(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            calls = []
            creates = []

            async def fake_list(project_id, page_size, page_token):
                calls.append((project_id, page_size, page_token))
                if page_token is None:
                    return conversations.ConversationPage([
                        {"conversation_id": "c1", "project_id": "p9",
                         "environment_id": "w2", "title": "",
                         "run_state": "RUN_STATE_IDLE"},
                    ], "s2", None)
                if page_token == "s2":
                    return conversations.ConversationPage([
                        {"conversation_id": "c2", "project_id": "p9",
                         "environment_id": "w1", "title": "",
                         "run_state": "RUN_STATE_IDLE"},
                    ], None, None)
                raise AssertionError("unexpected page token")

            async def fake_get(cid):
                environment = "w2" if cid == "c1" else "w1"
                return conversations.Conversation(cid, "p9", environment, "RUN_STATE_IDLE", ())

            async def fake_create(project_id, prompt, *, environment_id, title, model):
                creates.append((project_id, environment_id))
                return conversations.WriteReceipt(
                    "created", "c-new", None, True,
                    conversations.Conversation("c-new", "p9", "w1", "RUN_STATE_IDLE", ()))

            with isolated_env(home):
                app = sidecar.Sidecar(instance_id="a" * 32, list_conversations=fake_list,
                                      get_conversation=fake_get, create_conversation=fake_create)
                data = await app.dispatch(
                    "start", {"project_id": "p9", "environment_id": "w1",
                              "prompt": "x"}, "1" * 32)
                self.assertEqual(data["conversation_id"], "c-new")
                self.assertEqual(data["environment_id"], "w1")
                self.assertEqual(creates, [("p9", "w1")])
                self.assertEqual(calls, [("p9", 20, None), ("p9", 20, "s2")])

    async def test_rejected_targets_never_write(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            write_project_config(home, "p1.json", config("p1", "项目", [("w1", "测试")]))
            writes = []
            calls = []

            async def fake_create(project_id, prompt, *, environment_id, title, model):
                writes.append((project_id, prompt, environment_id, title, model))
                return conversations.WriteReceipt("created", "c1", None, True)

            async def fake_list(project_id, page_size, page_token):
                calls.append((project_id, page_size, page_token))
                return conversations.ConversationPage([], None, None)

            async def fake_get(cid):
                return conversations.Conversation(cid, "p1", "w1", "RUN_STATE_IDLE", ())

            with isolated_env(home):
                app = sidecar.Sidecar(
                    instance_id="a" * 32, create_conversation=fake_create,
                    list_conversations=fake_list, get_conversation=fake_get)
                for index, args in enumerate([
                    {"project_id": "missing", "prompt": "x"},
                    {"project_id": "p1", "environment_id": "bad", "prompt": "x"},
                ]):
                    with self.assertRaises(sidecar.SidecarError) as ctx:
                        await app.dispatch("start", args, f"{index + 1:032x}")
                    self.assertEqual(ctx.exception.code, "target_unverified")
                self.assertEqual(writes, [])
                self.assertEqual(calls[0][0], "missing")


class OffLoopCatalogTests(unittest.IsolatedAsyncioTestCase):
    async def test_blocked_config_scan_keeps_completed_task_and_other_requests_responsive(self):
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            entered = threading.Event()
            release = threading.Event()
            original = targets.load_catalog

            def blocked_catalog(root=None):
                entered.set()
                deadline = time.monotonic() + 3.0
                while not release.is_set() and time.monotonic() < deadline:
                    time.sleep(0.005)
                return original(root)

            with isolated_env(home):
                async with ReplayHarness(home) as h:
                    started = await h.app.dispatch("start", {
                        "project_id": "p1", "environment_id": "w1",
                        "prompt": "配置扫描期间可查询",
                    }, h.next_req())
                    task_id = started["task_id"]
                    rows = [make_user_input(0, "配置扫描期间可查询"),
                            make_reply(1, "已完成答案")]
                    append_main_rows(home, "c1", rows)
                    append_full_rows(home, "c1", rows)
                    await h.stop(fully_idle=True)
                    await h.sync(task_id)
                    done = await h.status(task_id)
                    self.assertEqual(done["state"], "completed")

                    with mock.patch.object(targets, "load_catalog",
                                           side_effect=blocked_catalog):
                        pending = asyncio.create_task(h.app.dispatch(
                            "projects", {"page_size": 20}, h.next_req()))
                        deadline = time.monotonic() + 1.0
                        while not entered.is_set():
                            if time.monotonic() > deadline:
                                self.fail("配置扫描未进入线程屏障")
                            await asyncio.sleep(0.01)
                        status = await asyncio.wait_for(
                            h.app.dispatch("status", {"task_id": task_id},
                                           h.next_req()), timeout=0.5)
                        self.assertEqual(status["state"], "completed")
                        self.assertEqual(status["result"]["text"], "已完成答案")
                        release.set()
                        data = await asyncio.wait_for(pending, timeout=2.0)
                        self.assertEqual(data["items"][0]["project_id"], "p1")
                    release.set()


if __name__ == "__main__":
    unittest.main()
