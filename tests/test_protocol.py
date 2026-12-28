import unittest

import helpers  # noqa: F401 确保测试插件目录在 sys.path
import protocol


class ProtocolValidationTests(unittest.TestCase):
    def test_shared_formats_aliases_and_defaults(self):
        self.assertEqual(protocol.PROTOCOL_VERSION, 1)
        self.assertEqual(protocol.expand_model("neon-high"), "gemini-4-neon-high")
        self.assertEqual(protocol.expand_model("neon-xhigh"), "gemini-4-neon-xhigh")
        self.assertEqual(protocol.expand_model("custom-model"), "custom-model")
        self.assertIsNone(protocol.expand_model(None))
        self.assertEqual((protocol.DEFAULT_PAGE_SIZE, protocol.DEFAULT_OFFSET,
                          protocol.DEFAULT_LIMIT, protocol.DEFAULT_TIMEOUT),
                         (20, 0, 4096, 30))
        self.assertTrue(protocol.valid_id("p_1-a"))
        self.assertTrue(protocol.valid_task_id("a" * 32 + "." + "b" * 32))
        self.assertTrue(protocol.valid_request_id("c" * 32))
        self.assertTrue(protocol.valid_model("gemini-4-neon-xhigh"))
        self.assertFalse(protocol.valid_id("bad/id"))
        self.assertFalse(protocol.valid_model("bad model"))

    def test_validate_args_accepts_contract_and_rejects_bypasses(self):
        valid = [
            ("projects", {"page_size": 20, "cursor": "tok"}),
            ("sessions", {"project_id": "p1", "page_size": 1}),
            ("start", {"project_id": "p1", "prompt": "x",
                       "environment_id": "w1", "title": "标题", "model": "m-1"}),
            ("send", {"conversation_id": "c1", "prompt": "x",
                      "expected_project_id": "p1",
                      "expected_environment_id": None}),
            ("status", {"task_id": "a" * 32 + "." + "b" * 32,
                        "offset": 0, "limit": 16384}),
            ("status", {"conversation_id": "c1"}),
            ("wait", {"task_id": "a" * 32 + "." + "b" * 32,
                      "timeout_seconds": 0}),
        ]
        for op, args in valid:
            with self.subTest(op=op, args=args):
                protocol.validate_args(op, args)
        invalid = [
            ("projects", {"page_size": True}),
            ("projects", {"page_size": 101}),
            ("projects", {"cursor": "a\nb"}),
            ("sessions", {"page_size": 20}),
            ("start", {"project_id": "p1"}),
            ("start", {"project_id": "p1", "prompt": "   "}),
            ("start", {"project_id": "p1", "prompt": "x", "unknown": 1}),
            ("send", {"conversation_id": "c1", "prompt": "-model"}),
            ("send", {"conversation_id": "c1", "prompt": "x",
                      "expected_environment_id": "bad/id"}),
            ("status", {"conversation_id": "c1", "offset": 0}),
            ("status", {"task_id": "bad"}),
            ("wait", {"task_id": "a" * 32 + "." + "b" * 32,
                      "timeout_seconds": 1.5}),
            ("unknown", {}),
        ]
        for op, args in invalid:
            with self.subTest(op=op, args=args):
                with self.assertRaises(protocol.ProtocolError) as ctx:
                    protocol.validate_args(op, args)
                self.assertEqual(ctx.exception.code, "invalid_request")


if __name__ == "__main__":
    unittest.main()
