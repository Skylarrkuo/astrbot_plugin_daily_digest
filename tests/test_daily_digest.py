"""离线回归测试：使用真实 httpx MockTransport，AstrBot 只替换宿主接口。"""

import asyncio
import importlib.util
import json
import logging
import sys
import tempfile
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

ROOT = Path(__file__).resolve().parents[1]


class Star:
    def __init__(self, context):
        self.context = context


class MessageChain:
    def __init__(self):
        self.chain = []

    def message(self, text):
        self.chain.append(text)
        return self


class Event:
    unified_msg_origin = "bot-instance:GroupMessage:123"

    def get_platform_name(self):
        return "aiocqhttp"

    def get_group_id(self):
        return "123"

    def plain_result(self, text):
        return text

    async def send(self, chain):
        if not hasattr(self, "sent"):
            self.sent = []
        self.sent.append(chain)


class ImageComponent:
    def __init__(self, content):
        self.content = content

    @staticmethod
    def fromBytes(content):
        return ImageComponent(content)


def load_plugin():
    def decorator(*args, **kwargs):
        return lambda func: func

    modules = {
        name: types.ModuleType(name)
        for name in (
            "astrbot",
            "astrbot.api",
            "astrbot.api.event",
            "astrbot.api.star",
            "astrbot.api.message_components",
        )
    }
    test_logger = logging.getLogger("test.digest")
    test_logger.addHandler(logging.NullHandler())
    test_logger.propagate = False
    modules["astrbot.api"].logger = test_logger
    modules["astrbot.api"].AstrBotConfig = dict
    event = modules["astrbot.api.event"]
    event.AstrMessageEvent = Event
    event.MessageChain = MessageChain
    event.filter = types.SimpleNamespace(
        command=decorator,
        permission_type=decorator,
        on_astrbot_loaded=decorator,
        PermissionType=types.SimpleNamespace(ADMIN="admin"),
    )
    star = modules["astrbot.api.star"]
    star.Star = Star
    star.Context = object
    star.StarTools = types.SimpleNamespace()
    modules["astrbot.api.message_components"].At = lambda **kw: kw
    modules["astrbot.api.message_components"].Image = ImageComponent
    package = types.ModuleType("digest_under_test")
    package.__path__ = [str(ROOT)]
    modules["digest_under_test"] = package
    spec = importlib.util.spec_from_file_location("digest_under_test.main", ROOT / "main.py")
    mod = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, modules):
        spec.loader.exec_module(mod)
    return mod


plugin = load_plugin()


class DigestTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(patch.stopall)
        self.data_dir = Path(self.temp.name)
        patch.object(
            plugin.DailyDigestPlugin, "_resolve_data_dir", return_value=self.data_dir
        ).start()
        patch.object(plugin.DailyDigestPlugin, "_ensure_scheduler").start()
        # 重载时构造函数就会清理 14 天前的记录，需要在初始化前固定时钟。
        self.now = datetime(2026, 11, 11, 8, 0, tzinfo=timezone(timedelta(hours=8)))
        patch.object(plugin.DailyDigestPlugin, "_now", lambda instance: self.now).start()
        patch.object(plugin.asyncio, "sleep", new=AsyncMock()).start()
        self.context = types.SimpleNamespace(send_message=AsyncMock(return_value=True))
        self.p = plugin.DailyDigestPlugin(
            self.context, {"news60s_image": False, "other_images": False, "enable_epic": False}
        )
        self.addAsyncCleanup(self.p.terminate)

    def transport(self, handler):
        self.p._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    async def collect(self, handler):
        return "\n".join([text async for text in handler(Event())])

    async def test_reset_commands_are_independent(self):
        event = Event()
        event.message_str = "/订阅重置"
        reply = await anext(self.p.cmd_subscribe_resets(event))
        self.assertIn("Codex、Antigravity、Claude、Grok Bot", reply)
        self.assertEqual(self.p._all_targets(), {})
        await self.collect(self.p.cmd_subscribe)
        event.message_str = "/退订重置 grok bot，Claude Antigravity"
        await anext(self.p.cmd_unsubscribe_resets(event))
        self.assertIn("AI 重置提醒：Codex\n", await self.collect(self.p.cmd_status))
        event.message_str = "/退订重置 unknown"
        self.assertIn("请选择", await anext(self.p.cmd_unsubscribe_resets(event)))
        self.assertIn(event.unified_msg_origin, self.p._resets)
        event.message_str = "/退订重置"
        await anext(self.p.cmd_unsubscribe_resets(event))
        self.assertFalse(self.p._resets)
        self.assertIn(event.unified_msg_origin, self.p._all_targets())
        self.p._get_json = AsyncMock()
        await self.p._poll_resets()
        self.p._get_json.assert_not_awaited()

    async def test_reset_history_confirmation_and_restart(self):
        event = Event()
        event.message_str = "/订阅重置 Codex"
        self.p._change_resets(event, True)
        old = {"id": "old", "status": "confirmed", "updatedAt": self.now.isoformat()}
        new = {
            "id": "new", "status": "announced", "label": "全员重置",
            "updatedAt": (self.now + timedelta(minutes=1)).isoformat(),
            "schedule": {"label": "北京时间 10:00"},
        }
        data = {"events": [old, new, dict(old, id="unknown", updatedAt=None)]}
        requests = []

        def handler(request):
            requests.append(request.url.path)
            return httpx.Response(200, json=data)

        self.transport(handler)
        await self.p._poll_resets()
        await self.p._poll_resets()
        self.assertEqual(requests, ["/api/v1/codex-resets/recent"])
        send = self.context.send_message
        send.assert_awaited_once()
        text = send.await_args.args[1].chain[0]
        self.assertIn("预告", text)
        self.assertIn("北京时间 10:00", text)
        self.assertNotIn("全员重置", text)
        restored = plugin.DailyDigestPlugin(self.context)
        self.addAsyncCleanup(restored.terminate)
        restored._get_json = AsyncMock(return_value=data)
        await restored._poll_resets()
        send.assert_awaited_once()
        new.update(status="confirmed", confirmationBasis="receipt_review")
        restored._reset_due.clear()
        await restored._poll_resets()
        self.assertEqual(send.await_count, 2)
        text = send.await_args.args[1].chain[0]
        self.assertIn("已确认", text)
        self.assertIn("到账反馈", text)
        self.assertNotIn("10:00", text)

    async def test_reset_retry_only_failed_session_and_product_isolation(self):
        event = Event()
        event.message_str = "/订阅重置 codex claude"
        self.p._change_resets(event, True)
        event.unified_msg_origin = "bot:FriendMessage:456"
        self.p._change_resets(event, True)
        data = {"events": [{
            "id": "1", "type": "reset_credit", "status": "announced",
            "updatedAt": (self.now + timedelta(seconds=10)).isoformat(),
        }]}
        self.p._get_json = AsyncMock(side_effect=[ValueError(), data, ValueError(), data])
        send = self.p._send_messages = AsyncMock(side_effect=[True, False, True])
        await self.p._poll_resets()
        self.p._reset_due.clear()
        await self.p._poll_resets()
        self.assertEqual(send.await_count, 3)
        self.assertEqual(send.await_args.args[0], event.unified_msg_origin)
        self.assertIn("发重置卡", send.await_args.args[1][0])

    async def test_reset_withdrawal_and_cancellation_during_send(self):
        event = Event()
        event.message_str = "/订阅重置 grok"
        self.p._change_resets(event, True)
        post = {"action": "withdraw", "publishedAt": "2026-11-11T01:00:00Z"}
        data = {"events": [], "activities": [
            dict(post, id="a"), dict(post, id="b"), dict(post, id="c", action=None),
        ]}
        self.p._get_json = AsyncMock(return_value=data)
        self.p._send_messages = AsyncMock(side_effect=[True, asyncio.CancelledError()])
        with self.assertRaises(asyncio.CancelledError):
            await self.p._poll_resets()
        restored = plugin.DailyDigestPlugin(self.context)
        self.addAsyncCleanup(restored.terminate)
        restored._get_json = AsyncMock(return_value=data)
        await restored._poll_resets()
        self.context.send_message.assert_awaited_once()
        self.assertIn("已撤回", self.context.send_message.await_args.args[1].chain[0])

    async def test_cross_midnight_catchup(self):
        self.now = self.now.replace(hour=0, minute=5)
        self.p.config["push_times"] = ["23:55", "08:00"]
        self.p._run_scheduled_push = AsyncMock()
        await self.p._check_schedule()
        self.p._run_scheduled_push.assert_awaited_once_with("2026-11-10|23:55")

    async def test_expired_catchup_does_not_send(self):
        self.now += timedelta(minutes=16)
        self.p._run_scheduled_push = AsyncMock()
        await self.p._check_schedule()
        self.p._run_scheduled_push.assert_not_awaited()

    async def test_content_failure_retries_in_window(self):
        self.p.config["subscribers"] = [Event.unified_msg_origin]
        self.p._build_digest = AsyncMock(side_effect=[RuntimeError("offline"), ["recovered"]])
        await self.p._check_schedule()
        self.assertFalse(self.p._state["runs"]["2026-11-11|08:00"]["done"])
        await self.p._check_schedule()
        self.assertEqual(self.p._build_digest.await_count, 1)
        self.now += timedelta(seconds=61)
        await self.p._check_schedule()
        self.assertTrue(self.p._state["runs"]["2026-11-11|08:00"]["done"])
        self.context.send_message.assert_awaited_once()

    async def test_partial_send_resumes_after_restart_without_rebuild(self):
        umo = Event.unified_msg_origin
        self.p.config["subscribers"] = [umo]
        self.p._build_digest = AsyncMock(return_value=["part 1", "part 2"])
        self.context.send_message.side_effect = [True, asyncio.CancelledError()]
        with self.assertRaises(asyncio.CancelledError):
            await self.p._check_schedule()
        state = json.loads(self.p._state_path.read_text(encoding="utf-8"))
        self.assertEqual(state["runs"]["2026-11-11|08:00"]["progress"][umo], 1)
        restored = plugin.DailyDigestPlugin(self.context, self.p.config)
        self.addAsyncCleanup(restored.terminate)
        restored._now = lambda: self.now
        restored._build_digest = AsyncMock(side_effect=AssertionError("must reuse snapshot"))
        self.context.send_message.reset_mock(side_effect=True)
        await restored._check_schedule()
        self.context.send_message.assert_awaited_once()
        self.assertEqual(self.context.send_message.call_args.args[1].chain, ["part 2"])
        await restored._check_schedule()
        self.assertEqual(self.context.send_message.await_count, 1)

    async def test_failed_target_only_retries_remaining_fragments(self):
        a, b = "bot:FriendMessage:a", "bot:FriendMessage:b"
        self.p.config["subscribers"] = [a, b]
        self.p._build_digest = AsyncMock(return_value=["one", "two"])
        self.context.send_message.side_effect = [True, True, True, False, False, False]
        await self.p._check_schedule()
        run = self.p._state["runs"]["2026-11-11|08:00"]
        self.assertEqual(run["ok"], [a])
        self.assertFalse(run["done"])
        self.now += timedelta(seconds=61)
        self.context.send_message.reset_mock(side_effect=True)
        await self.p._check_schedule()
        self.context.send_message.assert_awaited_once()
        self.assertEqual(self.context.send_message.call_args.args[0], b)
        self.assertEqual(self.context.send_message.call_args.args[1].chain, ["two"])
        self.assertTrue(run["done"])

    async def test_manual_target_status_and_unsubscribe_survive_reload(self):
        umo = Event.unified_msg_origin
        self.p.config["subscribers"] = [umo]
        self.assertIn("✅ 已订阅", await self.collect(self.p.cmd_status))
        self.assertIn(umo, await self.collect(self.p.cmd_status))
        self.assertIn("已取消订阅", await self.collect(self.p.cmd_unsubscribe))
        self.assertNotIn(umo, self.p._all_targets())
        restored = plugin.DailyDigestPlugin(self.context, self.p.config)
        self.addAsyncCleanup(restored.terminate)
        self.assertNotIn(umo, restored._all_targets())
        self.assertIn("订阅成功", await self.collect(restored.cmd_subscribe))
        self.assertIn(umo, restored._all_targets())

    async def test_disk_failure_does_not_change_subscription(self):
        with patch.object(self.p, "_save_json", side_effect=OSError("disk full")):
            result = await self.collect(self.p.cmd_subscribe)
        self.assertIn("保存失败", result)
        self.assertNotIn(Event.unified_msg_origin, self.p._all_targets())

    async def test_unsubscribe_disk_failure_preserves_active_target(self):
        self.p.config["subscribers"] = [Event.unified_msg_origin]
        with patch.object(self.p, "_save_json", side_effect=OSError("disk full")):
            self.assertIn("原订阅仍生效", await self.collect(self.p.cmd_unsubscribe))
        self.assertIn(Event.unified_msg_origin, self.p._all_targets())

    async def test_invalid_target_rejected(self):
        self.p.config["subscribers"] = ["bot:BadType:1", ":GroupMessage:1", "bot:GroupMessage:"]
        self.assertEqual(self.p._all_targets(), {})

    async def test_malformed_state_does_not_break_scheduler(self):
        self.p._save_json(
            self.p._state_path,
            {
                "runs": {
                    "2026-11-11|08:00": {"ok": 123, "retry_at": "bad"},
                    "other": None,
                }
            },
        )
        restored = plugin.DailyDigestPlugin(self.context, {})
        self.addAsyncCleanup(restored.terminate)
        restored._now = lambda: self.now
        await restored._check_schedule()

    async def test_concurrent_requests_are_coalesced(self):
        calls = []

        def handler(request):
            calls.append(request)
            return httpx.Response(200, json={"data": {"date": "2026-11-11", "news": ["news"]}})

        self.transport(handler)
        results = await asyncio.gather(*(self.p.fetch_60s() for _ in range(20)))
        self.assertEqual(len(calls), 1)
        self.assertTrue(all(r == results[0] for r in results))

    async def test_etag_and_minimum_poll_interval(self):
        calls = []

        def handler(request):
            calls.append(request)
            if len(calls) == 1:
                return httpx.Response(200, json={"items": []}, headers={"ETag": '"v1"'})
            self.assertEqual(request.headers.get("If-None-Match"), '"v1"')
            return httpx.Response(304)

        self.transport(handler)
        url = self.p._aihot_url("hot-topics")
        await self.p._get_json(url)
        await self.p._get_json(url)
        self.assertEqual(len(calls), 1)
        self.p._http_cache[url]["expires"] = 0
        self.assertEqual(await self.p._get_json(url), {"items": []})
        self.assertEqual(len(calls), 2)

    async def test_retry_after_applies_across_aihot_endpoints(self):
        calls = []

        def handler(request):
            calls.append(request)
            return httpx.Response(429, json={"code": "rate_limit"}, headers={"Retry-After": "120"})

        self.transport(handler)
        before = plugin.time.monotonic()
        with self.assertRaisesRegex(RuntimeError, "429"):
            await self.p.fetch_aihot_hot()
        with self.assertRaisesRegex(RuntimeError, "秒后"):
            await self.p.fetch_aihot_selected()
        self.assertEqual(len(calls), 1)
        self.assertGreaterEqual(self.p._host_cooldowns["aihot.news"], before + 120)

    async def test_http_date_retry_after_and_503(self):
        from email.utils import format_datetime

        value = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=180))
        self.assertGreater(plugin.retry_after_seconds(value), 175)
        self.assertEqual(plugin.retry_after_seconds("NaN"), 0)
        self.transport(lambda r: httpx.Response(503, headers={"Retry-After": value}))
        with self.assertRaises(RuntimeError):
            await self.p._get_json(self.p._aihot_url("items"))
        self.assertGreater(self.p._host_cooldowns["aihot.news"], plugin.time.monotonic() + 175)

    async def test_aihot_5xx_has_no_immediate_retry(self):
        calls = []

        def handler(request):
            calls.append(request)
            return httpx.Response(500)

        self.transport(handler)
        for _ in range(2):
            with self.assertRaises(RuntimeError):
                await self.p.fetch_aihot_hot()
        self.assertEqual(len(calls), 1)

    async def test_security_error_preserves_request_id(self):
        self.transport(lambda r: httpx.Response(566, json={"requestId": "req-test"}))
        with self.assertRaisesRegex(RuntimeError, "req-test"):
            await self.p.fetch_aihot_hot()

    async def test_security_errors_stop_after_one_delayed_retry(self):
        calls = []

        def handler(request):
            calls.append(request)
            return httpx.Response(567, json={"requestId": "req-blocked"})

        self.transport(handler)
        url = self.p._aihot_url("hot-topics")
        for _ in range(3):
            with self.assertRaisesRegex(RuntimeError, "req-blocked"):
                await self.p.fetch_aihot_hot()
            self.p._http_cache[url]["retry_at"] = 0
        self.assertEqual(len(calls), 2)

    async def test_shared_cache_ttl_takes_precedence(self):
        self.transport(
            lambda r: httpx.Response(
                200, json={"items": []}, headers={"Cache-Control": "max-age=0, s-maxage=180"}
            )
        )
        url = self.p._aihot_url("hot-topics")
        before = plugin.time.monotonic()
        await self.p._get_json(url)
        self.assertGreaterEqual(self.p._http_cache[url]["expires"], before + 180)

    async def test_hot_topics_skips_malformed_entries(self):
        self.p._get_json = AsyncMock(return_value={"items": [None, {}, {"title": "valid"}]})
        text = await self.p.fetch_aihot_hot()
        self.assertIn("TOP1", text)
        self.assertIn("1. valid", text)

    async def test_empty_selected_is_valid_response(self):
        self.p._get_json = AsyncMock(return_value={"items": []})
        self.assertIn("暂无精选", await self.p.fetch_aihot_selected())

    async def test_news_payload_type_is_checked(self):
        self.p._get_json = AsyncMock(return_value={"data": ["bad"]})
        with self.assertRaisesRegex(TypeError, "data 字段"):
            await self.p.fetch_60s()

    async def test_configuration_change_invalidates_rendered_cache(self):
        self.p._get_json = AsyncMock(return_value={"data": {"news": ["first", "second"]}})
        self.assertIn("second", await self.p.fetch_60s())
        self.p.config["news60s_limit"] = 1
        self.assertNotIn("second", await self.p.fetch_60s())

    async def test_midnight_invalidates_rendered_cache(self):
        self.p._get_json = AsyncMock(return_value={"data": {"news": ["first"]}})
        await self.p.fetch_60s()
        self.now += timedelta(days=1)
        await self.p.fetch_60s()
        self.assertEqual(self.p._get_json.await_count, 2)

    async def test_gold_scaling_change_and_quote_time(self):
        stamp = int(self.now.timestamp())
        self.p._get_json = AsyncMock(
            return_value={
                "data": {
                    "f43": 88342,
                    "f59": 2,
                    "f170": -123,
                    "f86": stamp,
                }
            }
        )
        text = await self.p._fetch_gold_one("118.AU9999", "gold", "元/克", "https://test")
        self.assertIn("883.42 元/克", text)
        self.assertIn("▼ 1.23%", text)
        self.assertIn("行情 11-11 08:00", text)

    async def test_gold_rejects_nonfinite_price_and_missing_precision(self):
        for data in ({"f43": "NaN", "f59": 2}, {"f43": 1234}):
            self.p._get_json = AsyncMock(return_value={"data": data})
            with self.assertRaises(ValueError):
                await self.p._fetch_gold_one("a", "", "", "https://test")

    async def test_single_module_commands_split_long_messages(self):
        self.p.config["max_message_length"] = 300
        self.p.fetch_aihot_hot = AsyncMock(return_value="a" * 900)
        parts = [text async for text in self.p.cmd_aihot(Event())]
        self.assertTrue(all(len(text) <= 300 for text in parts))
        self.assertEqual("".join(parts), "a" * 900)

    async def test_partial_module_failure_keeps_other_content(self):
        self.p.config.update({"enable_gold": False, "max_message_length": 300})
        self.p.fetch_60s = AsyncMock(return_value="news\n" * 130)
        self.p.fetch_aihot_hot = AsyncMock(side_effect=ValueError("unavailable"))
        messages = await self.p._build_digest()
        self.assertTrue(all(len(m) <= 300 for m in messages))
        self.assertIn("news", "".join(messages))
        self.assertIn("部分内容获取失败", "".join(messages))

    async def test_cancelled_module_cancels_digest(self):
        self.p.config.update({"enable_gold": False, "enable_aihot_hot": False})
        self.p.fetch_60s = AsyncMock(side_effect=asyncio.CancelledError())
        with self.assertRaises(asyncio.CancelledError):
            await self.p._build_digest()

    async def test_unsupported_proactive_platform_is_failure(self):
        info = types.SimpleNamespace(id="bot-instance", support_proactive_message=False)
        self.context.platform_manager = types.SimpleNamespace(
            platform_insts=[types.SimpleNamespace(meta=lambda: info)]
        )
        self.assertFalse(await self.p._send_messages(Event.unified_msg_origin, ["news"]))
        self.context.send_message.assert_not_awaited()

    async def test_qq_silent_skip_is_not_counted_as_success(self):
        info = types.SimpleNamespace(id="bot-instance", name="qq_official")
        self.context.platform_manager = types.SimpleNamespace(
            platform_insts=[
                types.SimpleNamespace(
                    meta=lambda: info, _session_scene={}, _session_last_message_id={}
                ),
            ]
        )
        self.assertFalse(await self.p._send_messages(Event.unified_msg_origin, ["news"]))
        self.context.send_message.assert_not_awaited()

    async def test_qq_ready_group_can_send(self):
        info = types.SimpleNamespace(id="bot-instance", name="qq_official")
        self.context.platform_manager = types.SimpleNamespace(
            platform_insts=[
                types.SimpleNamespace(
                    meta=lambda: info,
                    _session_scene={"123": "group"},
                    _session_last_message_id={},
                    _allow_group_proactive_send=True,
                ),
            ]
        )
        self.assertTrue(await self.p._send_messages(Event.unified_msg_origin, ["news"]))
        self.context.send_message.assert_awaited_once()

    async def test_http_client_is_closed_on_terminate(self):
        self.transport(lambda r: httpx.Response(200, json={}))
        client = self.p._client
        await self.p.terminate()
        self.assertTrue(client.is_closed)

    def write_image(self, name="test.png"):
        from PIL import Image

        path = self.p._media_dir / name
        Image.new("RGB", (100, 180), "white").save(path)
        return {"type": "image", "path": name, "fallback": ["backup one", "backup two"]}

    async def test_picture_defaults_and_independent_switches(self):
        self.p.config.update({"news60s_image": True, "other_images": False})
        payload = self.write_image()
        self.p._fetch_news_image = AsyncMock(return_value=payload["path"])
        self.p._build_sections = AsyncMock(
            return_value=(
                [
                    {"key": "60s", "text": "60s\nnews", "ok": True},
                    {"key": "gold", "text": "gold text", "ok": True},
                ],
                2,
            )
        )
        messages = await self.p._build_digest()
        self.assertIsInstance(messages[0], dict)
        self.assertEqual(messages[1], "gold text")

    async def test_official_image_download_and_cache(self):
        import io

        from PIL import Image

        content = io.BytesIO()
        Image.new("RGB", (120, 200), "blue").save(content, format="PNG")
        calls = []

        def handler(request):
            calls.append(request)
            self.assertEqual(request.url.params["encoding"], "image-proxy")
            return httpx.Response(
                200, content=content.getvalue(), headers={"Content-Type": "image/png"}
            )

        self.transport(handler)
        name = await self.p._fetch_news_image()
        self.assertTrue((self.p._media_dir / name).is_file())
        self.assertEqual(await self.p._fetch_news_image(), name)
        self.assertEqual(len(calls), 1)

    async def test_news_image_uses_json_image_url(self):
        self.p._news_image_url[self.p._cache_key("60s")] = "https://cdn.example/news.png"
        calls = []
        self.p._save_news_image = lambda b: "downloaded.png"
        self.transport(lambda r: calls.append(r) or httpx.Response(200, content=b"fake"))
        await self.p._fetch_news_image()
        self.assertEqual(str(calls[0].url), "https://cdn.example/news.png")

    async def test_news_original_failure_uses_local_card(self):
        self.p._fetch_news_image = AsyncMock(side_effect=ValueError("not an image"))
        messages = await self.p._section_images(
            {"key": "60s", "text": "60 秒新闻\n\n1. 中文新闻内容"}, 300
        )
        self.assertTrue(messages[0]["path"].startswith("card-"))
        self.assertTrue((self.p._media_dir / messages[0]["path"]).is_file())

    async def test_json_failure_can_still_send_original(self):
        self.p.config.update(
            {"news60s_image": True, "enable_aihot_hot": False, "enable_gold": False}
        )
        self.p.fetch_60s = AsyncMock(side_effect=ValueError("JSON offline"))
        name = self.write_image()["path"]
        self.p._fetch_news_image = AsyncMock(return_value=name)
        messages = await self.p._build_digest()
        self.assertEqual(messages[0]["path"], name)

    async def test_custom_news_limit_renders_instead_of_using_full_original(self):
        self.p.config["news60s_limit"] = 3
        self.p._fetch_news_image = AsyncMock(side_effect=AssertionError("full image disallowed"))
        messages = await self.p._section_images(
            {"key": "60s", "text": "新闻\n\n1. 限制后的新闻"}, 300
        )
        self.assertTrue(messages[0]["path"].startswith("card-"))
        self.p._fetch_news_image.assert_not_awaited()

    async def test_renderer_failure_falls_back_to_text(self):
        self.p.config["other_images"] = True
        self.p._build_sections = AsyncMock(
            return_value=(
                [
                    {"key": "gold", "text": "gold fallback", "ok": True},
                ],
                1,
            )
        )
        with patch.object(plugin, "render_cards", side_effect=OSError("missing font")):
            self.assertEqual(await self.p._build_digest(), ["gold fallback"])

    async def test_image_send_failure_falls_back_to_text(self):
        payload = self.write_image()
        self.context.send_message.side_effect = [False, False, False, True, True]
        self.assertTrue(await self.p._send_messages(Event.unified_msg_origin, [payload]))
        calls = self.context.send_message.call_args_list
        self.assertIsInstance(calls[0].args[1].chain[0], ImageComponent)
        self.assertEqual(calls[3].args[1].chain, ["backup one"])
        self.assertEqual(calls[4].args[1].chain, ["backup two"])

    async def test_missing_cached_image_can_use_persisted_fallback(self):
        payload = {"type": "image", "path": "missing.png", "fallback": ["snapshot text"]}
        self.assertTrue(await self.p._send_messages(Event.unified_msg_origin, [payload]))
        self.assertEqual(self.context.send_message.call_args.args[1].chain, ["snapshot text"])

    async def test_fallback_progress_survives_restart(self):
        umo = Event.unified_msg_origin
        self.p.config["subscribers"] = [umo]
        payload = self.write_image()
        self.p._build_digest = AsyncMock(return_value=[payload])
        self.context.send_message.side_effect = [
            False,
            False,
            False,
            True,
            asyncio.CancelledError(),
        ]
        with self.assertRaises(asyncio.CancelledError):
            await self.p._check_schedule()
        restored = plugin.DailyDigestPlugin(self.context, self.p.config)
        restored._now = lambda: self.now
        self.addAsyncCleanup(restored.terminate)
        self.context.send_message.reset_mock(side_effect=True)
        await restored._check_schedule()
        self.context.send_message.assert_awaited_once()
        self.assertEqual(self.context.send_message.call_args.args[1].chain, ["backup two"])

    async def test_passive_query_sends_image_through_event(self):
        event = Event()
        payload = self.write_image()
        self.p._build_digest = AsyncMock(return_value=[payload])
        self.assertEqual([r async for r in self.p.cmd_gold(event)], [])
        self.assertIsInstance(event.sent[0].chain[0], ImageComponent)
        self.context.send_message.assert_not_awaited()

    async def test_rendered_long_content_is_paginated_without_lost_rows(self):
        from PIL import Image

        text = "AI 热榜\n\n" + "\n".join(f"{i}. 独立中文资讯内容" for i in range(1, 101))
        pages = plugin.render_cards(text, "aihot_hot", self.p._media_dir)
        self.assertGreater(len(pages), 1)
        fallback = "\n".join(p["text"] for p in pages)
        for i in range(1, 101):
            self.assertEqual(fallback.count(f"\n{i}. 独立中文资讯内容"), 1)
        for page in pages:
            with Image.open(self.p._media_dir / page["path"]) as image:
                self.assertLessEqual(image.height, 2400)

    async def test_epic_query_and_country_parameters(self):
        self.p._get_json = AsyncMock(
            return_value={"data": {"Catalog": {"searchStore": {"elements": []}}}}
        )
        self.p.config["epic_country"] = "us"
        text = await self.p.fetch_epic()
        self.assertIn("当前暂无", text)
        self.assertEqual(self.p._get_json.call_args.kwargs["params"]["country"], "US")

    async def test_epic_can_be_queried_when_daily_module_disabled(self):
        self.assertNotIn("epic", self.p._enabled_modules())
        self.p.fetch_epic = AsyncMock(return_value="Epic\n\n可领取")
        self.assertIn("可领取", await self.collect(self.p.cmd_epic))

    async def test_epic_output_and_timezone(self):
        start = "2026-11-10T16:00:00Z"
        end = "2026-11-12T16:00:00Z"
        self.p._get_json = AsyncMock(return_value=epic_data([game("测试游戏", start, end)]))
        text = await self.p.fetch_epic()
        self.assertIn("2026-11-13 00:00", text)
        self.assertIn("测试游戏", text)
        self.assertIn("原价", text)

    async def test_image_links_can_be_enabled_or_disabled(self):
        section = {"key": "aihot_hot", "text": "热榜\n1. 新闻"}
        page = {"path": "card.png", "text": "backup", "links": ["新闻\nhttps://example.com/item"]}
        with patch.object(plugin, "render_cards", return_value=[page]):
            messages = await self.p._section_images(section, 300)
            self.assertEqual(len(messages), 2)
            self.assertIn("https://example.com/item", messages[1])
            self.p.config["image_link_text"] = False
            self.assertEqual(len(await self.p._section_images(section, 300)), 1)

    async def test_links_kept_in_fallback_but_not_drawn_on_card(self):
        from PIL import ImageDraw

        drawn = []
        original = ImageDraw.ImageDraw.text

        def spy(draw, xy, text, *args, **kwargs):
            drawn.append(text)
            return original(draw, xy, text, *args, **kwargs)

        text = "AI 热榜 · 11-11\n1. 可读新闻标题\n   └ 信息来源 · https://example.com/very-long-url"
        with patch.object(ImageDraw.ImageDraw, "text", new=spy):
            pages = plugin.render_cards(text, "aihot_hot", self.p._media_dir)
        self.assertFalse(any("https://" in line for line in drawn))
        self.assertIn("https://example.com/very-long-url", pages[0]["text"])
        self.assertIn("https://example.com/very-long-url", pages[0]["links"][0])

    async def test_ten_news_items_are_balanced_across_pages(self):
        text = "AI 热榜 · 11-11\n" + "\n".join(f"{i}. 清晰的新闻标题" for i in range(1, 11))
        pages = plugin.render_cards(text, "aihot_hot", self.p._media_dir)
        self.assertEqual(len(pages), 2)
        self.assertIn("5. 清晰的新闻标题", pages[0]["text"])
        self.assertNotIn("6. 清晰的新闻标题", pages[0]["text"])
        self.assertIn("10. 清晰的新闻标题", pages[1]["text"])

    async def test_epic_picture_fallback_keeps_activity_status(self):
        text = "Epic 限免 · 11-11\n当前可领取\n1. 当前游戏\n   领取截止：2026-11-13\n即将免费\n1. 后续游戏\n   开始：2026-11-13"
        pages = plugin.render_cards(text, "epic", self.p._media_dir)
        self.assertIn("当前可领取\n1. 当前游戏", pages[0]["text"])
        self.assertIn("即将免费\n1. 后续游戏", pages[0]["text"])

    async def test_epic_cache_expires_by_next_promotion_boundary(self):
        self.p._get_json = AsyncMock(
            return_value=epic_data(
                [
                    game("soon", "2026-11-10T00:00:00Z", "2026-11-11T00:00:20Z"),
                ]
            )
        )
        before = plugin.time.monotonic()
        await self.p.fetch_epic()
        expiry, _ = self.p._cache[self.p._cache_key("epic")]
        self.assertLessEqual(expiry - before, 21)

    async def test_epic_cover_download_is_cached(self):
        import io

        from PIL import Image

        content = io.BytesIO()
        Image.new("RGB", (80, 120), "red").save(content, format="PNG")
        calls = []
        self.transport(
            lambda request: calls.append(request) or httpx.Response(200, content=content.getvalue())
        )
        identity = "测试游戏\nhttps://store.epicgames.com/zh-CN/p/test-game"
        self.p._epic_covers[self.p._cache_key("epic")] = {
            identity: "https://cdn1.epicgames.com/cover.png"
        }
        first = await self.p._fetch_epic_covers()
        self.assertEqual(await self.p._fetch_epic_covers(), first)
        self.assertEqual(len(calls), 1)
        self.assertTrue(Path(first[identity]).name.startswith("cover-"))

    async def test_epic_cover_failure_does_not_prevent_cards_or_links(self):
        url = "https://store.epicgames.com/zh-CN/p/test-game"
        self.p._epic_covers[self.p._cache_key("epic")] = {
            f"测试游戏\n{url}": "https://cdn1.epicgames.com/missing.png"
        }
        calls = []
        self.transport(lambda request: calls.append(request) or httpx.Response(404))
        section = {
            "key": "epic",
            "text": f"Epic 限免 · 11-11\n当前可领取\n1. 测试游戏\n   开始：2026-11-06 00:00\n   领取截止：2026-11-13 00:00\n   {url}",
        }
        messages = await self.p._section_images(section, 1500)
        self.assertIsInstance(messages[0], dict)
        self.assertIn(url, messages[1])
        self.assertIn("2026-11-13 00:00", "".join(messages[0]["fallback"]))
        await self.p._fetch_epic_covers()
        self.assertEqual(len(calls), 1)

    async def test_epic_cover_switch_skips_download(self):
        self.p.config.update({"epic_covers": False, "image_link_text": False})
        self.p._fetch_epic_covers = AsyncMock(side_effect=AssertionError("must not download"))
        messages = await self.p._section_images({"key": "epic", "text": "Epic\n1. 测试游戏"}, 1500)
        self.assertIsInstance(messages[0], dict)
        self.p._fetch_epic_covers.assert_not_awaited()

    async def test_epic_text_query_does_not_download_covers(self):
        item = game("测试游戏", "2026-11-10T00:00:00Z", "2026-11-12T00:00:00Z")
        item["keyImages"] = [
            {"type": "OfferImageTall", "url": "https://cdn1.epicgames.com/cover.jpg"}
        ]
        self.p._get_json = AsyncMock(return_value=epic_data([item]))
        self.p._download_image = AsyncMock(side_effect=AssertionError("text query"))
        messages = await self.p._build_digest("epic")
        self.assertTrue(all(isinstance(part, str) for part in messages))
        self.p._download_image.assert_not_awaited()

    async def test_epic_cover_layout_preserves_time_link_and_game_identity(self):
        from PIL import Image

        common_url = "https://store.epicgames.com/zh-CN/free-games"
        covers = {}
        text = "Epic 限免 · 11-11\n当前可领取\n"
        for i, color in enumerate(("red", "blue"), 1):
            path = self.p._media_dir / f"cover-test-{i}.png"
            Image.new("RGB", (80, 120), color).save(path)
            covers[f"游戏{i}\n{common_url}"] = str(path)
            text += f"{i}. 游戏{i}\n   开始：2026-11-06 00:00\n   领取截止：2026-11-13 00:00\n   {common_url}\n"
        pages = plugin.render_cards(text, "epic", self.p._media_dir, covers=covers)
        self.assertIn("2026-11-06 00:00", pages[0]["text"])
        self.assertIn("2026-11-13 00:00", pages[0]["text"])
        self.assertEqual(len(pages[0]["links"]), 2)
        with Image.open(self.p._media_dir / pages[0]["path"]) as image:
            self.assertEqual(image.getpixel((100, 300)), (255, 0, 0))
            self.assertEqual(image.getpixel((100, 736)), (0, 0, 255))

    async def test_epic_cover_pagination_keeps_all_games(self):
        from PIL import Image

        text = "Epic 限免 · 11-11\n当前可领取\n" + "\n".join(
            f"{i}. 游戏{i}\n   开始：2026-11-06 00:00\n   领取截止：2026-11-13 00:00\n   https://store.epicgames.com/p/game-{i}"
            for i in range(1, 7)
        )
        pages = plugin.render_cards(text, "epic", self.p._media_dir, covers={})
        self.assertEqual(len(pages), 2)
        backup = "\n".join(page["text"] for page in pages)
        for i in range(1, 7):
            self.assertEqual(backup.count(f"{i}. 游戏{i}"), 1)
        for page in pages:
            with Image.open(self.p._media_dir / page["path"]) as image:
                self.assertLessEqual(image.height, 2400)

    async def test_broken_cover_displays_placeholder(self):
        from PIL import ImageDraw

        drawn = []
        original = ImageDraw.ImageDraw.text

        def spy(draw, xy, text, *args, **kwargs):
            drawn.append(text)
            return original(draw, xy, text, *args, **kwargs)

        text = "Epic · 11-11\n当前可领取\n1. 测试\n   https://store.epicgames.com/p/test"
        with patch.object(ImageDraw.ImageDraw, "text", new=spy):
            plugin.render_cards(
                text,
                "epic",
                self.p._media_dir,
                covers={"https://store.epicgames.com/p/test": "does-not-exist.png"},
            )
        self.assertIn("封面暂缺", drawn)


def game(title, start, end, *, upcoming=False, discount=0, price=0):
    return {
        "id": title,
        "title": title,
        "catalogNs": {"mappings": [{"pageSlug": "test-game"}]},
        "price": {"totalPrice": {"discountPrice": price, "fmtPrice": {"originalPrice": "¥99"}}},
        "promotions": {
            "upcomingPromotionalOffers" if upcoming else "promotionalOffers": [
                {
                    "promotionalOffers": [
                        {
                            "startDate": start,
                            "endDate": end,
                            "discountSetting": {"discountPercentage": discount},
                        }
                    ]
                }
            ]
        },
    }


def epic_data(games):
    return {"data": {"Catalog": {"searchStore": {"elements": games}}}}


class EpicParsingTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 11, 8, tzinfo=timezone.utc)

    def parse(self, games):
        return plugin.parse_promotions(epic_data(games), self.now)

    def test_current_and_upcoming_separated(self):
        current, upcoming = self.parse(
            [
                game("current", "2026-11-10T00:00:00Z", "2026-11-12T00:00:00Z"),
                game("next", "2026-11-12T00:00:00Z", "2026-11-19T00:00:00Z", upcoming=True),
            ]
        )
        self.assertEqual([g["title"] for g in current], ["current"])
        self.assertEqual([g["title"] for g in upcoming], ["next"])
        self.assertTrue(current[0]["url"].endswith("/p/test-game"))

    def test_end_boundary_is_exclusive(self):
        current, _ = self.parse([game("expired", "2026-11-10T00:00:00Z", "2026-11-11T08:00:00Z")])
        self.assertEqual(current, [])

    def test_start_boundary_is_inclusive(self):
        current, _ = self.parse([game("live", "2026-11-11T08:00:00Z", "2026-11-12T00:00:00Z")])
        self.assertEqual(len(current), 1)

    def test_normal_discount_is_not_free(self):
        current, _ = self.parse(
            [
                game("half off", "2026-11-10T00:00:00Z", "2026-11-12T00:00:00Z", discount=50),
                game("not zero", "2026-11-10T00:00:00Z", "2026-11-12T00:00:00Z", price=200),
            ]
        )
        self.assertEqual(current, [])

    def test_duplicate_and_invalid_entries_are_isolated(self):
        valid = game("valid", "2026-11-10T00:00:00Z", "2026-11-12T00:00:00Z")
        current, _ = self.parse([None, {}, valid, valid, game("bad", "oops", "oops")])
        self.assertEqual(len(current), 1)

    def test_upcoming_does_not_require_current_zero_price(self):
        _, upcoming = self.parse(
            [
                game(
                    "future",
                    "2026-11-12T00:00:00Z",
                    "2026-11-19T00:00:00Z",
                    upcoming=True,
                    price=200,
                )
            ]
        )
        self.assertEqual(len(upcoming), 1)

    def test_absent_slug_uses_free_games_page(self):
        item = game("no link", "2026-11-10T00:00:00Z", "2026-11-12T00:00:00Z")
        item.pop("catalogNs")
        current, _ = self.parse([item])
        self.assertTrue(current[0]["url"].endswith("/free-games"))

    def test_malformed_top_level_is_error(self):
        with self.assertRaises(ValueError):
            plugin.parse_promotions({}, self.now)

    def test_official_tall_cover_is_preferred(self):
        item = game("covered", "2026-11-10T00:00:00Z", "2026-11-12T00:00:00Z")
        item["keyImages"] = [
            {"type": "OfferImageWide", "url": "https://cdn1.epicgames.com/wide.jpg"},
            {"type": "OfferImageTall", "url": "https://cdn1.epicgames.com/tall.jpg"},
        ]
        current, _ = self.parse([item])
        self.assertTrue(current[0]["cover_url"].endswith("tall.jpg"))

    def test_invalid_or_untrusted_cover_urls_are_ignored(self):
        item = game("valid", "2026-11-10T00:00:00Z", "2026-11-12T00:00:00Z")
        item["keyImages"] = [
            None,
            {"url": "file:///private/image.png"},
            {"url": "https://evil-epicgames.com/cover.jpg"},
            {"url": "http://cdn1.epicgames.com/cover.jpg"},
        ]
        current, _ = self.parse([item])
        self.assertIsNone(current[0]["cover_url"])


if __name__ == "__main__":
    unittest.main()
