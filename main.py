"""AstrBot 每日资讯推送插件。

每天定时向订阅会话推送：
- 60 秒读懂世界（60s.viki.moe）
- AI HOT 热榜 Top N（aihot.news）
- 今日金价（东方财富行情接口）

同时提供手动查询指令，支持按会话订阅 / 退订。
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import io
import json
import math
import os
import re
import tempfile
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import httpx
from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.message_components import At, Image
from astrbot.api.star import Context, Star, StarTools

from . import resets
from .epic import parse_promotions
from .rendering import render_cards

try:  # AstrBot 旧版本没有导出 AstrBotConfig，仅用于类型标注
    from astrbot.api import AstrBotConfig
except ImportError:  # pragma: no cover
    AstrBotConfig = dict  # type: ignore[misc,assignment]

PLUGIN_NAME = "astrbot_plugin_daily_digest"
PLUGIN_VERSION = "1.4.0"

DEFAULT_TIMEZONE = "Asia/Shanghai"
DEFAULT_60S_API = "https://60s.viki.moe/v2/60s"
DEFAULT_AIHOT_BASE = "https://aihot.news/api/v1"
DEFAULT_AIHOT_UA = f"aihot-api/2.0.0 astrbot-daily-digest/{PLUGIN_VERSION}"
DEFAULT_GOLD_API = "https://push2.eastmoney.com/api/qt/stock/get"
DEFAULT_EPIC_API = "https://store-site-backend-static.ak.epicgames.com/freeGamesPromotions"
DEFAULT_GOLD_ITEMS = [
    "118.AU9999|黄金9999|元/克",
    "113.aum|沪金主连|元/克",
    "101.GC00Y|COMEX黄金|美元/盎司",
]

WEEKDAYS_SHORT = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]

# 定时任务的容错窗口：机器人晚启动/短暂卡顿在这个时间内仍会补推
CATCHUP_MINUTES = 15
# 每个目标发送失败后的重试次数与间隔
SEND_RETRIES = 2
SEND_RETRY_DELAY = 5
# 各模块手动查询的内存缓存时间（秒），避免频繁点击触发上游限流
CACHE_TTL = {"60s": 600, "aihot_hot": 300, "aihot_selected": 300, "gold": 60, "epic": 300}
# 上游可重试状态码
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def cached_module(key: str):
    """合并同一板块的并发查询，缓存检查在锁内执行。"""

    def decorate(func):
        @functools.wraps(func)
        async def wrapped(self, *args, **kwargs):
            async with self._module_locks.setdefault(key, asyncio.Lock()):
                return await func(self, *args, **kwargs)

        return wrapped

    return decorate


def valid_umo(value: str) -> bool:
    parts = value.split(":", 2)
    return (
        len(parts) == 3
        and bool(parts[0].strip())
        and parts[1] in {"FriendMessage", "GroupMessage", "OtherMessage"}
        and bool(parts[2].strip())
    )


def retry_after_seconds(value: str) -> float:
    """Retry-After 支持秒数和 HTTP-date，不能将服务端等待时间截短。"""
    try:
        seconds = float(value)
    except (ValueError, TypeError):
        try:
            seconds = parsedate_to_datetime(value).timestamp() - time.time()
        except (ValueError, TypeError, OverflowError):
            return 0.0
    return max(0.0, seconds) if math.isfinite(seconds) else 0.0


# ---------------------------------------------------------------------------
# 工具函数（不依赖插件实例，方便测试）
# ---------------------------------------------------------------------------
def split_text(text: str, limit: int) -> list[str]:
    """按行切分超长文本，尽量不破坏行结构。"""
    limit = max(200, int(limit or 1500))
    if len(text) <= limit:
        return [text]

    chunks: list[str] = []
    current = ""
    for line in text.split("\n"):
        while len(line) > limit:
            if current:
                chunks.append(current)
                current = ""
            chunks.append(line[:limit])
            line = line[limit:]
        if not current:
            current = line
        elif len(current) + 1 + len(line) <= limit:
            current += "\n" + line
        else:
            chunks.append(current)
            current = line
    if current:
        chunks.append(current)
    return chunks or [text]


def parse_gold_item(raw: str) -> tuple[str, str, str] | None:
    """解析金价配置项：secid|名称|单位。"""
    parts = [p.strip() for p in str(raw).split("|")]
    if not parts or not parts[0]:
        return None
    secid = parts[0]
    if not re.fullmatch(r"[A-Za-z0-9._-]+", secid):
        return None
    name = parts[1] if len(parts) > 1 else ""
    unit = parts[2] if len(parts) > 2 else ""
    return secid, name, unit


def format_number(value: float, digits: int) -> str:
    """格式化价格，保留指定小数位。"""
    if digits <= 0:
        return f"{value:,.0f}"
    return f"{value:,.{digits}f}"


def truncate(text: str, length: int) -> str:
    text = " ".join(str(text).split())
    if length > 0 and len(text) > length:
        return text[:length].rstrip() + "…"
    return text


# ---------------------------------------------------------------------------
# 插件主体（AstrBot 会自动识别 Star 子类，元数据以 metadata.yaml 为准）
# ---------------------------------------------------------------------------
class DailyDigestPlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig | None = None):
        super().__init__(context)
        self.config = config if config is not None else {}
        self._tz = self._load_timezone(str(self._cfg("timezone", DEFAULT_TIMEZONE)))
        self._data_dir = self._resolve_data_dir()
        self._subs_path = self._data_dir / "subscriptions.json"
        self._state_path = self._data_dir / "state.json"
        self._media_dir = self._data_dir / "media"
        self._media_dir.mkdir(parents=True, exist_ok=True)
        self._news_image_url: dict[str, str] = {}
        self._epic_covers: dict[str, dict[str, str]] = {}
        self._downloaded_images: dict[str, str] = {}
        self._image_errors: dict[str, float] = {}

        self._subs: dict[str, dict[str, Any]] = self._load_subs()
        self._reset_path = self._data_dir / "reset_subscriptions.json"
        self._resets = {}
        for umo, products in self._load_json(self._reset_path, {}).items():
            if valid_umo(umo) and isinstance(products, dict):
                self._resets[umo] = {
                    key: sub for key, sub in products.items()
                    if key in resets.PRODUCTS and isinstance(sub, dict)
                    and isinstance(sub.get("since"), (float, int))
                    and isinstance(sub.get("seen", []), list)
                    and all(isinstance(item, str) for item in sub.get("seen", []))
                }
        self._reset_due: dict[str, float] = {}
        self._reset_task: asyncio.Task | None = None
        self._state: dict[str, Any] = self._load_json(self._state_path, {})
        if not isinstance(self._state.get("runs"), dict):
            self._state["runs"] = {}
        self._state["runs"] = {k: v for k, v in self._state["runs"].items() if isinstance(v, dict)}
        for run in self._state["runs"].values():
            if not isinstance(run.get("ok"), list):
                run["ok"] = []
            try:
                retry_at = float(run.get("retry_at") or 0)
                run["retry_at"] = retry_at if math.isfinite(retry_at) else 0
            except (TypeError, ValueError):
                run["retry_at"] = 0

        self._lock = asyncio.Lock()
        self._push_lock = asyncio.Lock()
        self._cache: dict[str, tuple[float, str]] = {}
        self._module_locks: dict[str, asyncio.Lock] = {}
        self._http_locks: dict[str, asyncio.Lock] = {}
        self._http_cache: dict[str, dict[str, Any]] = {}
        self._host_cooldowns: dict[str, float] = {}
        self._client: httpx.AsyncClient | None = None
        self._stopping = False
        self._task: asyncio.Task | None = None
        self._warned: set[str] = set()
        self._prune_state()

        # 插件加载时 AstrBot 已处于事件循环中；极少数情况下拿不到 loop，则等指令触发时再启动
        self._ensure_scheduler()

        logger.info(
            "[每日资讯] v%s 已加载，推送时间：%s，已有订阅：%s 个",
            PLUGIN_VERSION,
            "、".join(self._push_times()) or "未配置",
            len(self._subs),
        )

    # ------------------------------------------------------------------
    # 基础工具
    # ------------------------------------------------------------------
    def _cfg(self, key: str, default: Any = None) -> Any:
        try:
            value = self.config.get(key, default)
        except Exception:
            return default
        return default if value is None else value

    def _warn_once(self, key: str, message: str, *args: Any) -> None:
        if key in self._warned:
            return
        self._warned.add(key)
        logger.warning(message, *args)

    def _cfg_bool(self, key: str, default: bool = False) -> bool:
        value = self._cfg(key, default)
        if isinstance(value, str):
            return value.strip().lower() in {"1", "true", "yes", "on", "是"}
        return bool(value)

    def _cfg_int(self, key: str, default: int, low: int = -(10**9), high: int = 10**9) -> int:
        try:
            value = int(self._cfg(key, default))
        except (TypeError, ValueError):
            value = default
        return max(low, min(high, value))

    def _cfg_str(self, key: str, default: str = "") -> str:
        value = self._cfg(key, default)
        return str(value).strip() if value is not None else default

    def _cfg_list(self, key: str, default: list[str] | None = None) -> list[str]:
        value = self._cfg(key, default or [])
        if isinstance(value, str):
            items = re.split(r"[,，\n]", value)
        elif isinstance(value, (list, tuple)):
            items = value
        else:
            items = []
        result: list[str] = []
        for item in items:
            text = str(item).strip()
            if text and text not in result:
                result.append(text)
        return result

    @staticmethod
    def _load_timezone(name: str):
        name = (name or DEFAULT_TIMEZONE).strip() or DEFAULT_TIMEZONE
        try:
            from zoneinfo import ZoneInfo

            return ZoneInfo(name)
        except Exception:
            logger.warning("[每日资讯] 时区 %s 不可用，回退到 UTC+8", name)
            return timezone(timedelta(hours=8), "UTC+8")

    def _now(self) -> datetime:
        return datetime.now(self._tz)

    def _resolve_data_dir(self) -> Path:
        try:
            path = StarTools.get_data_dir(PLUGIN_NAME)
            path.mkdir(parents=True, exist_ok=True)
            return path
        except Exception:
            path = Path("data") / "plugin_data" / PLUGIN_NAME
            path.mkdir(parents=True, exist_ok=True)
            return path

    @staticmethod
    def _load_json(path: Path, default: Any) -> Any:
        try:
            if path.exists():
                with path.open("r", encoding="utf-8") as fh:
                    data = json.load(fh)
                return data if isinstance(data, type(default)) else default
        except Exception as e:
            logger.warning("[每日资讯] 读取 %s 失败：%s", path.name, e)
        return default

    @staticmethod
    def _save_json(path: Path, data: Any) -> None:
        tmp = path.with_suffix(path.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)

    def _load_subs(self) -> dict[str, dict[str, Any]]:
        raw = self._load_json(self._subs_path, {})
        sessions = raw.get("sessions") if isinstance(raw, dict) else None
        if not isinstance(sessions, dict):
            return {}
        return {
            str(umo): meta
            for umo, meta in sessions.items()
            if isinstance(meta, dict) and valid_umo(str(umo))
        }

    async def _set_subscription(self, umo: str, meta: dict[str, Any]) -> None:
        """先写入快照再发布内存状态；磁盘失败时保留原订阅。"""
        async with self._lock:
            sessions = {**self._subs, umo: meta}
            self._save_json(self._subs_path, {"version": 1, "sessions": sessions})
            self._subs = sessions

    async def _save_state(self) -> None:
        async with self._lock:
            self._save_json(self._state_path, self._state)

    def _enabled_modules(self) -> list[str]:
        modules = []
        if self._cfg_bool("enable_60s", True):
            modules.append("60s")
        if self._cfg_bool("enable_aihot_hot", True):
            modules.append("aihot_hot")
        if self._cfg_bool("enable_aihot_selected", False):
            modules.append("aihot_selected")
        if self._cfg_bool("enable_gold", True):
            modules.append("gold")
        if self._cfg_bool("enable_epic", True):
            modules.append("epic")
        return modules

    # ------------------------------------------------------------------
    # 定时调度
    # ------------------------------------------------------------------
    def _ensure_scheduler(self) -> None:
        if self._stopping:
            return
        if self._task is not None and not self._task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._task = None
            return
        self._task = loop.create_task(self._scheduler_loop())

    def _push_times(self) -> list[str]:
        result: list[str] = []
        for raw in self._cfg_list("push_times", ["08:00"]):
            match = re.fullmatch(r"([01]?\d|2[0-3]):([0-5]\d)", raw)
            if not match:
                self._warn_once(f"time:{raw}", "[每日资讯] 忽略无效推送时间：%s", raw)
                continue
            value = f"{int(match.group(1)):02d}:{match.group(2)}"
            if value not in result:
                result.append(value)
        return sorted(result)

    async def _scheduler_loop(self) -> None:
        # 稍等片刻，让 AstrBot 完成启动
        await asyncio.sleep(5)
        logger.info("[每日资讯] 定时任务已启动")
        while not self._stopping:
            try:
                if self._resets and (self._reset_task is None or self._reset_task.done()):
                    self._reset_task = asyncio.create_task(self._poll_resets())
                await self._check_schedule()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("[每日资讯] 定时任务异常：%s", e, exc_info=True)
            await asyncio.sleep(20)

    def _save_resets(self, umo: str, products: dict) -> None:
        # 在同一事件循环内同步替换快照，中间不让出控制权。
        sessions = self._resets.copy()
        if products:
            sessions[umo] = products
        else:
            sessions.pop(umo, None)
        self._save_json(self._reset_path, sessions)
        self._resets = sessions

    async def _poll_resets(self) -> None:
        for key, name in resets.PRODUCTS.items():
            if time.monotonic() < self._reset_due.get(key, 0):
                continue
            targets = {u: p[key] for u, p in self._resets.items() if key in p}
            if not targets:
                continue
            try:
                data = await self._get_json(
                    self._aihot_url(f"{key}-resets/recent"), headers=self._aihot_headers()
                )
                items = sorted(resets.updates(key, data), key=lambda item: item[1] or 0)
                for umo, sub in targets.items():
                    await self._send_resets(umo, key, sub, items)
            except Exception as e:
                logger.warning("[每日资讯] %s 重置消息检查失败：%s", name, e)
            finally:
                self._reset_due[key] = time.monotonic() + 600

    async def _send_resets(self, umo: str, key: str, sub: dict, items: list) -> None:
        seen = dict.fromkeys(sub.get("seen", []))
        for identity, changed, text in items:
            if self._resets.get(umo, {}).get(key) is not sub:
                return  # 请求或发送期间已退订或重新订阅
            if identity in seen:
                continue
            # 无时间戳的记录以首次成功读取的快照为基准。
            historical = changed is not None and changed <= sub["since"]
            undated_initial = changed is None and "seen" not in sub
            if historical:
                continue
            if undated_initial:
                seen[identity] = None
                continue
            if not await self._send_messages(umo, [text]):
                continue
            if self._resets.get(umo, {}).get(key) is not sub:
                return
            seen[identity] = None
            # 成功一条就落盘，下一条发送中途重启也能续发。
            sub = {**sub, "seen": list(seen)[-512:]}
            self._save_resets(umo, {**self._resets[umo], key: sub})
        if self._resets.get(umo, {}).get(key) is sub:
            # 保留近期标识，避免快照短暂缺项后重复通知。
            progress = list(seen)[-512:]
            if progress != sub.get("seen"):
                updated = {**sub, "seen": progress}
                self._save_resets(umo, {**self._resets[umo], key: updated})

    async def _check_schedule(self) -> None:
        now = self._now()
        catchup = self._cfg_int("catchup_minutes", CATCHUP_MINUTES, 1, 120)
        # 昨日 23:xx 的任务可能仍处于今日 00:xx 的补推窗口中。
        for day in (now - timedelta(days=1), now):
            for hhmm in self._push_times():
                hour, minute = (int(x) for x in hhmm.split(":"))
                scheduled = day.replace(hour=hour, minute=minute, second=0, microsecond=0)
                if not (scheduled <= now < scheduled + timedelta(minutes=catchup)):
                    continue
                key = f"{scheduled:%Y-%m-%d}|{hhmm}"
                run = self._state["runs"].get(key, {})
                if run.get("done") or float(run.get("retry_at") or 0) > now.timestamp():
                    continue
                await self._run_scheduled_push(key)

    async def _run_scheduled_push(self, key: str) -> None:
        async with self._push_lock:
            run = self._state.setdefault("runs", {}).setdefault(
                key, {"ok": [], "failed": [], "done": False}
            )
            if run.get("done"):
                return

            targets = self._all_targets()
            if not targets:
                logger.info("[每日资讯] 到达推送时间 %s，但没有订阅目标", key)
                run.update({"done": True, "finished_at": self._now().isoformat()})
                await self._save_state()
                return

            # 保存完整消息快照后再发出，重启或补发时沿用相同内容和分片。
            messages = run.get("messages")
            if (
                not isinstance(messages, list)
                or not messages
                or not all(self._valid_message(m) for m in messages)
            ):
                try:
                    messages = await self._build_digest()
                except Exception as e:
                    logger.error("[每日资讯] 定时推送构建内容失败：%s", e, exc_info=True)
                    run.update(
                        {
                            "done": False,
                            "error": str(e)[:300],
                            "retry_at": self._now().timestamp() + 60,
                        }
                    )
                    await self._save_state()
                    return
                run["messages"] = messages
                run.pop("error", None)
                await self._save_state()

            ok = {u for u in run.get("ok", []) if isinstance(u, str)}
            if not isinstance(run.get("progress"), dict):
                run["progress"] = {}
            failed: list[str] = []
            for umo, meta in targets.items():
                # 排队过程中允许退订立即生效。
                if umo in ok or umo not in self._all_targets():
                    continue
                sent = await self._send_messages(umo, messages, meta, run=run)
                if sent:
                    ok.add(umo)
                else:
                    failed.append(umo)
                run["ok"] = sorted(ok)
                run["failed"] = list(failed)
                await self._save_state()
                await asyncio.sleep(0.8)

            run["ok"] = sorted(ok)
            run["failed"] = failed
            run["done"] = not failed
            run["retry_at"] = self._now().timestamp() + 60 if failed else 0
            run["finished_at"] = self._now().isoformat()
            self._prune_state()
            await self._save_state()
            logger.info(
                "[每日资讯] 定时推送完成（%s）：成功 %s 个，失败 %s 个",
                key,
                len(ok),
                len(failed),
            )

    def _prune_state(self) -> None:
        cutoff = (self._now() - timedelta(days=14)).strftime("%Y-%m-%d")
        runs = self._state.get("runs", {})
        self._state["runs"] = {
            key: value for key, value in runs.items() if key.split("|", 1)[0] >= cutoff
        }
        referenced = {
            message.get("path")
            for run in self._state["runs"].values()
            for message in (run.get("messages") if isinstance(run.get("messages"), list) else [])
            if isinstance(message, dict)
        }
        # 保留与状态相近的有效期；仍被续发快照引用的图片不删除。
        for path in self._media_dir.glob("*.png"):
            if path.name not in referenced and path.stat().st_mtime < time.time() - 15 * 86400:
                path.unlink(missing_ok=True)

    # ------------------------------------------------------------------
    # 订阅管理
    # ------------------------------------------------------------------
    def _all_targets(self) -> dict[str, dict[str, Any]]:
        targets = {umo: dict(meta) for umo, meta in self._subs.items() if not meta.get("disabled")}
        for raw in self._cfg_list("subscribers", []):
            if not valid_umo(raw):
                self._warn_once(
                    f"target:{raw}",
                    "[每日资讯] subscribers 配置格式不正确，已忽略：%s",
                    raw,
                )
                continue
            if self._subs.get(raw, {}).get("disabled"):
                continue
            targets.setdefault(raw, {"umo": raw, "manual": True, "type": "", "platform": ""})
        return targets

    @staticmethod
    def _session_meta(event: AstrMessageEvent) -> dict[str, Any]:
        try:
            platform = event.get_platform_name()
        except Exception:
            platform = ""
        group_id = ""
        try:
            group_id = event.get_group_id() or ""
        except Exception as e:
            logger.debug("[每日资讯] 获取群号失败：%s", e)
        return {
            "umo": event.unified_msg_origin,
            "platform": platform,
            "type": "group" if group_id else "private",
            "group_id": group_id,
        }

    def _enabled_names(self) -> str:
        names = {
            "60s": "60 秒新闻",
            "aihot_hot": "AI HOT 热榜",
            "aihot_selected": "AI HOT 精选",
            "gold": "今日金价",
            "epic": "Epic 限免游戏",
        }
        modules = self._enabled_modules()
        return "、".join(names[m] for m in modules) or "（未启用任何模块）"

    # ------------------------------------------------------------------
    # 数据抓取
    # ------------------------------------------------------------------
    async def _get_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        default_headers = {
            "User-Agent": f"astrbot-daily-digest/{PLUGIN_VERSION}",
            "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate",
        }
        if headers:
            default_headers.update(headers)
        full_url = httpx.URL(url, params=params)
        key = str(full_url)
        host = full_url.host
        is_aihot = url.startswith(self._aihot_url(""))
        # AIHOT 同主机串行调用，使某个请求的 Retry-After 对其他端点也立即生效。
        lock_key = f"host:{host}" if is_aihot else key
        async with self._http_locks.setdefault(lock_key, asyncio.Lock()):
            now = time.monotonic()
            entry = self._http_cache.setdefault(key, {})
            if entry.get("expires", 0) > now and "data" in entry:
                return entry["data"]
            if entry.get("blocked_error"):
                raise RuntimeError(entry["blocked_error"])
            blocked_until = max(entry.get("retry_at", 0), self._host_cooldowns.get(host, 0))
            if blocked_until > now:
                raise RuntimeError(f"上游暂不可用，{math.ceil(blocked_until - now)} 秒后可重试")
            if entry.get("etag"):
                default_headers["If-None-Match"] = entry["etag"]
            if self._client is None or self._client.is_closed:
                self._client = httpx.AsyncClient(follow_redirects=True)
            attempts = 1 if is_aihot else 3
            delay = 0.0
            response: httpx.Response | None = None
            try:
                for attempt in range(attempts):
                    try:
                        response = await self._client.get(
                            full_url,
                            headers=default_headers,
                            timeout=self._cfg_int("request_timeout", 15, 3, 120),
                        )
                    except httpx.TransportError:
                        if attempt < attempts - 1:
                            await asyncio.sleep(1.5 * (attempt + 1))
                            continue
                        raise
                    if response.status_code in RETRYABLE_STATUS | {566, 567}:
                        delay = max(
                            1.5 * (attempt + 1),
                            retry_after_seconds(response.headers.get("Retry-After", "")),
                        )
                        if response.status_code in {429, 503}:
                            self._host_cooldowns[host] = time.monotonic() + max(60, delay)
                        if attempt < attempts - 1 and delay <= 5:
                            await asyncio.sleep(delay)
                            continue
                    if response.status_code == 304:
                        if "data" not in entry:
                            raise ValueError("上游返回 304，但没有可复用的响应")
                        data = entry["data"]
                    else:
                        if response.is_error:
                            try:
                                problem = response.json()
                            except ValueError:
                                problem = {}
                            detail = ""
                            if isinstance(problem, dict):
                                detail = " ".join(
                                    str(problem[k]) for k in ("code", "requestId") if problem.get(k)
                                )
                            raise RuntimeError(f"上游 HTTP {response.status_code} {detail}".strip())
                        data = response.json()
                    cache_control = response.headers.get("Cache-Control", "")
                    match = re.search(r"s-maxage=(\d+)", cache_control) or re.search(
                        r"max-age=(\d+)", cache_control
                    )
                    ttl = max(60, int(match.group(1)) if match else 60) if is_aihot else 0
                    entry.update(
                        {
                            "data": data,
                            "expires": time.monotonic() + ttl,
                            "retry_at": 0,
                            "failures": 0,
                            "security_failures": 0,
                        }
                    )
                    if response.status_code != 304:
                        entry["etag"] = response.headers.get("ETag")
                    return data
            except Exception as e:
                failures = min(7, entry.get("failures", 0) + 1)
                # 边缘安全拦截只允许退避后再试一次，再次失败保留 requestId 并停止自动请求。
                if response is not None and response.status_code in {566, 567}:
                    entry["security_failures"] = entry.get("security_failures", 0) + 1
                    if entry["security_failures"] >= 2:
                        entry["blocked_error"] = f"{e}；连续被安全规则拦截，请反馈数据源后重载插件"
                entry.update(
                    {
                        "failures": failures,
                        "retry_at": time.monotonic()
                        + max(delay, (60 if is_aihot else 10) * 2 ** (failures - 1)),
                    }
                )
                raise
        raise RuntimeError("请求重试次数已用尽")

    def _cache_key(self, key: str) -> str:
        # 修改条数/链接/接口等配置，或跨日后不能继续返回旧排版缓存。
        return json.dumps(
            [key, self._now().date().isoformat(), dict(self.config)],
            sort_keys=True,
            ensure_ascii=False,
            default=str,
        )

    def _cache_get(self, key: str) -> str | None:
        key = self._cache_key(key)
        item = self._cache.get(key)
        if not item:
            return None
        expires, text = item
        if time.monotonic() > expires:
            self._cache.pop(key, None)
            return None
        return text

    def _cache_set(self, key: str, text: str, ttl: int) -> None:
        now = time.monotonic()
        self._cache = {k: v for k, v in self._cache.items() if v[0] > now}
        self._cache[self._cache_key(key)] = (now + ttl, text)

    # ---- 60s -----------------------------------------------------------
    @cached_module("60s")
    async def fetch_60s(self) -> str:
        cached = self._cache_get("60s")
        if cached:
            return cached

        api = self._cfg_str("news60s_api", DEFAULT_60S_API) or DEFAULT_60S_API
        data = await self._get_json(api)
        if not isinstance(data, dict):
            raise TypeError("返回格式不是 JSON 对象")
        code = data.get("code")
        if code not in (None, 200, "200"):
            raise ValueError(f"接口返回 code={code}：{data.get('message', '')}")

        payload = data.get("data")
        if not isinstance(payload, dict):
            raise TypeError("新闻 data 字段异常")
        news = payload.get("news")
        if not isinstance(news, list) or not news:
            raise ValueError("没有获取到新闻内容")
        news = [item.strip() for item in news if isinstance(item, str) and item.strip()]
        if not news:
            raise ValueError("新闻条目为空或格式异常")
        image_url = payload.get("image")
        if isinstance(image_url, str) and image_url.startswith(("https://", "http://")):
            self._news_image_url[self._cache_key("60s")] = image_url

        limit = self._cfg_int("news60s_limit", 0, 0, 100)
        items = news[:limit] if limit > 0 else news
        date = str(payload.get("date") or self._now().strftime("%Y-%m-%d"))

        lines = [f"📰 每天 60 秒读懂世界 · {date}", ""]
        for index, item in enumerate(items, start=1):
            lines.append(f"{index}. {' '.join(str(item).split())}")

        tip = payload.get("tip")
        if tip and self._cfg_bool("news60s_tip", True):
            lines.extend(["", f"💬 {truncate(str(tip), 200)}"])

        text = "\n".join(lines)
        self._cache_set("60s", text, CACHE_TTL["60s"])
        return text

    # ---- AI HOT --------------------------------------------------------
    def _aihot_headers(self) -> dict[str, str]:
        ua = self._cfg_str("aihot_ua", DEFAULT_AIHOT_UA) or DEFAULT_AIHOT_UA
        return {"User-Agent": ua, "Accept": "application/json"}

    def _aihot_url(self, path: str) -> str:
        base = (self._cfg_str("aihot_api_base", DEFAULT_AIHOT_BASE) or DEFAULT_AIHOT_BASE).rstrip(
            "/"
        )
        return f"{base}/{path.lstrip('/')}"

    @cached_module("aihot_hot")
    async def fetch_aihot_hot(self) -> str:
        cached = self._cache_get("aihot_hot")
        if cached:
            return cached

        data = await self._get_json(self._aihot_url("hot-topics"), headers=self._aihot_headers())
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise TypeError("没有获取到热点数据")
        if not items:
            text = "🔥 AI HOT 热榜 · 当前暂无热点"
            self._cache_set("aihot_hot", text, CACHE_TTL["aihot_hot"])
            return text
        items = [i for i in items if isinstance(i, dict) and str(i.get("title") or "").strip()]

        limit = self._cfg_int("aihot_hot_limit", 10, 1, 10)
        items = items[:limit]
        show_links = self._cfg_bool("aihot_hot_links", True)
        date = self._now().strftime("%m-%d")

        lines = [f"🔥 AI HOT 热榜 TOP{len(items)} · {date}", ""]
        for index, item in enumerate(items, start=1):
            title = truncate(str(item.get("title") or ""), 200)
            if not title:
                continue
            lines.append(f"{index}. {title}")
            meta: list[str] = []
            source = item.get("source")
            if isinstance(source, dict) and source.get("name"):
                meta.append(str(source["name"]))
            source_count = item.get("sourceCount")
            if isinstance(source_count, int) and source_count > 1:
                meta.append(f"{source_count} 个信源")
            link = (
                (item.get("links") or {}).get("aihot")
                if isinstance(item.get("links"), dict)
                else None
            )
            if show_links and link:
                meta.append(str(link))
            if meta:
                lines.append("   └ " + " · ".join(meta))

        if len(lines) <= 2:
            raise ValueError("热点数据为空")
        text = "\n".join(lines)
        self._cache_set("aihot_hot", text, CACHE_TTL["aihot_hot"])
        return text

    @cached_module("aihot_selected")
    async def fetch_aihot_selected(self) -> str:
        cached = self._cache_get("aihot_selected")
        if cached:
            return cached

        limit = self._cfg_int("aihot_selected_limit", 5, 1, 50)
        data = await self._get_json(
            self._aihot_url("items"),
            params={"mode": "selected", "window": "24h", "limit": limit},
            headers=self._aihot_headers(),
        )
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise TypeError("没有获取到精选数据")
        if not items:
            text = "✨ AI HOT 精选 · 近 24 小时暂无精选"
            self._cache_set("aihot_selected", text, CACHE_TTL["aihot_selected"])
            return text
        items = [i for i in items if isinstance(i, dict) and str(i.get("title") or "").strip()]

        items = items[:limit]
        show_links = self._cfg_bool("aihot_hot_links", True)
        summary_len = self._cfg_int("aihot_selected_summary_length", 120, 0, 1000)
        date = self._now().strftime("%m-%d")

        lines = [f"✨ AI HOT 精选 · {date}", ""]
        for index, item in enumerate(items, start=1):
            title = truncate(str(item.get("title") or ""), 200)
            if not title:
                continue
            lines.append(f"{index}. {title}")
            if self._cfg_bool("aihot_selected_summary", True) and item.get("summary"):
                lines.append(f"   {truncate(str(item['summary']), summary_len)}")
            link = (
                (item.get("links") or {}).get("aihot")
                if isinstance(item.get("links"), dict)
                else None
            )
            if show_links and link:
                lines.append(f"   └ {link}")

        if len(lines) <= 2:
            raise ValueError("精选数据为空")
        text = "\n".join(lines)
        self._cache_set("aihot_selected", text, CACHE_TTL["aihot_selected"])
        return text

    # ---- 金价 ----------------------------------------------------------
    async def _fetch_gold_one(self, secid: str, name: str, unit: str, api: str) -> str:
        fields = "f43,f57,f58,f59,f60,f86,f170"
        data = await self._get_json(
            api,
            params={"secid": secid, "fields": fields},
            headers={"Referer": "https://quote.eastmoney.com/"},
        )
        payload = data.get("data") if isinstance(data, dict) else None
        if not isinstance(payload, dict) or payload.get("f43") in (None, "-", ""):
            raise ValueError("行情为空")

        display_name = name or str(payload.get("f58") or secid)
        try:
            digits = int(payload.get("f59"))
        except (TypeError, ValueError):
            raise ValueError("行情缺少价格精度") from None
        if not 0 <= digits <= 8:
            raise ValueError("行情价格精度异常")

        try:
            price = float(payload["f43"]) / (10**digits)
        except (TypeError, ValueError, KeyError):
            raise ValueError("价格字段异常") from None

        percent = None
        try:
            percent = float(payload["f170"]) / 100
        except (TypeError, ValueError, KeyError):
            pass

        if not math.isfinite(price) or price <= 0:
            raise ValueError("价格无效")
        if percent is not None and not math.isfinite(percent):
            percent = None

        if percent is None:
            change = ""
        elif percent > 0:
            change = f"  ▲ {abs(percent):.2f}%"
        elif percent < 0:
            change = f"  ▼ {abs(percent):.2f}%"
        else:
            change = "  持平"

        unit_text = f" {unit}" if unit else ""
        updated = ""
        try:
            stamp = float(payload.get("f86"))
            if math.isfinite(stamp) and stamp > 0:
                quoted = datetime.fromtimestamp(stamp, self._tz)
                updated = f"（行情 {quoted:%m-%d %H:%M}）"
        except (TypeError, ValueError, OverflowError, OSError):
            pass
        return f"• {display_name}：{format_number(price, digits)}{unit_text}{change}{updated}"

    @cached_module("gold")
    async def fetch_gold(self) -> str:
        cached = self._cache_get("gold")
        if cached:
            return cached

        raw_items = self._cfg_list("gold_items", DEFAULT_GOLD_ITEMS)
        if not raw_items:
            raise ValueError("未配置 gold_items")

        api = self._cfg_str("gold_api", DEFAULT_GOLD_API) or DEFAULT_GOLD_API
        lines = [f"💰 今日金价 · {self._now().strftime('%m-%d')}", ""]
        success = 0
        for raw in raw_items:
            parsed = parse_gold_item(raw)
            if not parsed:
                logger.warning("[每日资讯] 忽略无效金价配置：%s", raw)
                continue
            secid, name, unit = parsed
            try:
                line = await self._fetch_gold_one(secid, name, unit, api)
                lines.append(line)
                success += 1
            except Exception as e:
                label = name or secid
                logger.warning("[每日资讯] 金价 %s 获取失败：%s", label, e)
                lines.append(f"• {label}：获取失败")

        if success == 0:
            raise ValueError("所有金价品种均获取失败")
        text = "\n".join(lines)
        self._cache_set("gold", text, CACHE_TTL["gold"])
        return text

    # ------------------------------------------------------------------
    # Epic 限免
    @cached_module("epic")
    async def fetch_epic(self) -> str:
        cached = self._cache_get("epic")
        if cached:
            return cached
        country = self._cfg_str("epic_country", "CN").upper()
        if not re.fullmatch(r"[A-Z]{2}", country):
            raise ValueError("Epic 地区必须是两位国家代码，例如 CN、US")
        data = await self._get_json(
            DEFAULT_EPIC_API,
            params={
                "locale": "zh-CN",
                "country": country,
                "allowCountries": country,
            },
        )
        now = self._now()
        current, upcoming = parse_promotions(data, now)
        self._epic_covers[self._cache_key("epic")] = {
            f"{game['title']}\n{game['url']}": game["cover_url"]
            for game in current + upcoming
            if game["cover_url"]
        }
        lines = [
            f"Epic 限免游戏 · {now:%Y-%m-%d}",
            "",
            f"地区：{country} · 时间：{self._cfg_str('timezone', DEFAULT_TIMEZONE)}",
            "",
            "当前可领取",
        ]
        for i, game in enumerate(current, 1):
            lines.extend(
                [
                    f"{i}. {game['title']}",
                    f"   开始：{game['start'].astimezone(self._tz):%Y-%m-%d %H:%M}",
                    f"   领取截止：{game['end'].astimezone(self._tz):%Y-%m-%d %H:%M}",
                ]
            )
            if game["original_price"]:
                lines.append(f"   原价：{game['original_price']}")
            lines.append(f"   {game['url']}")
        if not current:
            lines.append("当前暂无可领取的限免游戏。")
        lines.extend(["", "即将免费"])
        for i, game in enumerate(upcoming, 1):
            lines.extend(
                [
                    f"{i}. {game['title']}",
                    f"   开始：{game['start'].astimezone(self._tz):%Y-%m-%d %H:%M}",
                    f"   截止：{game['end'].astimezone(self._tz):%Y-%m-%d %H:%M}",
                    f"   {game['url']}",
                ]
            )
        if not upcoming:
            lines.append("暂无已公布的后续限免。")
        lines.extend(["", "来源：Epic Games Store · 领取资格与实际活动以商店为准"])
        text = "\n".join(lines)
        ttl = CACHE_TTL["epic"]
        boundaries = [g["end"] for g in current] + [g["start"] for g in upcoming]
        if boundaries:
            ttl = max(1, min(ttl, math.ceil(min((b - now).total_seconds() for b in boundaries))))
        self._cache_set("epic", text, ttl)
        return text

    # 内容组装
    # ------------------------------------------------------------------
    async def _build_sections(self, only: str | None = None) -> tuple[list[dict[str, Any]], int]:
        """并发抓取并组装各板块。

        Returns:
            (sections, 成功数量)，section 包含 key / text / ok。
        """
        modules = self._enabled_modules()
        if only:
            modules = [only]

        jobs: list[tuple[str, Any]] = []
        if "60s" in modules:
            jobs.append(("60s", self.fetch_60s()))
        if "aihot_hot" in modules:
            jobs.append(("aihot_hot", self.fetch_aihot_hot()))
        if "aihot_selected" in modules:
            jobs.append(("aihot_selected", self.fetch_aihot_selected()))
        if "gold" in modules:
            jobs.append(("gold", self.fetch_gold()))
        if "epic" in modules:
            jobs.append(("epic", self.fetch_epic()))

        if not jobs:
            return [], 0

        results = await asyncio.gather(*(job for _, job in jobs), return_exceptions=True)
        sections: list[dict[str, Any]] = []
        success = 0
        names = {
            "60s": "60 秒新闻",
            "aihot_hot": "AI HOT 热榜",
            "aihot_selected": "AI HOT 精选",
            "gold": "今日金价",
            "epic": "Epic 限免游戏",
        }
        for (key, _), result in zip(jobs, results):
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, Exception):
                logger.warning("[每日资讯] %s 获取失败：%s", names[key], result)
                if (
                    key == "60s"
                    and self._cfg_bool("news60s_image", True)
                    and self._cfg_int("news60s_limit", 0) == 0
                    and self._cfg_bool("news60s_tip", True)
                ):
                    try:
                        path = await self._fetch_news_image()
                        sections.append(
                            {
                                "key": key,
                                "ok": True,
                                "original_image": path,
                                "text": "60 秒新闻原图已获取，文字备用内容暂不可用。",
                            }
                        )
                        success += 1
                        continue
                    except Exception as e:
                        logger.warning("[每日资讯] 60s 独立原图请求也失败：%s", e)
                sections.append(
                    {
                        "key": key,
                        "ok": False,
                        "text": f"⚠️ {names[key]}获取失败：{truncate(str(result), 120)}",
                    }
                )
            else:
                sections.append({"key": key, "ok": True, "text": str(result)})
                success += 1
        return sections, success

    @staticmethod
    def _header(now: datetime) -> str:
        return f"📮 每日资讯 · {now:%Y-%m-%d} {WEEKDAYS_SHORT[now.weekday()]}"

    def _footer(self) -> str:
        if not self._cfg_bool("show_footer", True):
            return ""
        return "————————————\n数据来源：60s.viki.moe · AIHOT · 东方财富 · Epic Games Store"

    @staticmethod
    def _summary(sections: list[dict[str, Any]]) -> str:
        failed = [s for s in sections if not s.get("ok")]
        if not failed:
            return ""
        return "⚠️ 部分内容获取失败：" + "、".join(
            {
                "60s": "60 秒新闻",
                "aihot_hot": "AI HOT 热榜",
                "aihot_selected": "AI HOT 精选",
                "gold": "今日金价",
                "epic": "Epic 限免游戏",
            }[s["key"]]
            for s in failed
        )

    async def _build_digest(self, only: str | None = None) -> list[str | dict[str, Any]]:
        """构建待发送的消息列表；开启 separate_messages 时每个板块一条。"""
        sections, success = await self._build_sections(only)
        if not sections:
            raise RuntimeError("没有启用任何资讯模块")
        if success == 0 and only is None:
            raise RuntimeError("所有资讯模块均获取失败")

        max_len = self._cfg_int("max_message_length", 1500, 300, 10000)
        now = self._now()

        if self._cfg_bool("news60s_image", True) or self._cfg_bool("other_images", True):
            messages: list[str | dict[str, Any]] = []
            for section in sections:
                image_enabled = self._cfg_bool(
                    "news60s_image" if section["key"] == "60s" else "other_images", True
                )
                if section["ok"] and image_enabled:
                    try:
                        messages.extend(await self._section_images(section, max_len))
                        continue
                    except Exception as e:
                        logger.warning(
                            "[每日资讯] %s 图片生成失败，回退文字：%s", section["key"], e
                        )
                messages.extend(split_text(section["text"], max_len))
            return messages

        if self._cfg_bool("separate_messages", False):
            parts = [section["text"] for section in sections]
        else:
            # 尽量按板块边界打包，避免把热榜/新闻从中间切开
            parts: list[str] = []
            current = ""
            for section in sections:
                text = section["text"]
                if not current:
                    current = text
                elif len(current) + 2 + len(text) <= max_len:
                    current += "\n\n" + text
                else:
                    parts.append(current)
                    current = text
            if current:
                parts.append(current)

        # 给第一条加日期标题，给最后一条加页脚
        if only is None:
            parts[0] = f"{self._header(now)}\n\n{parts[0]}"
            summary = self._summary(sections)
            footer = self._footer()
            tail = "\n\n".join(x for x in (summary, footer) if x)
            if tail:
                parts[-1] = f"{parts[-1]}\n\n{tail}"

        messages = []
        for part in parts:
            messages.extend(split_text(part, max_len))
        return [m for m in messages if m.strip()]

    @staticmethod
    def _valid_message(message: Any) -> bool:
        return isinstance(message, str) or (
            isinstance(message, dict)
            and message.get("type") == "image"
            and isinstance(message.get("path"), str)
            and isinstance(message.get("fallback"), list)
            and bool(message["fallback"])
            and all(isinstance(part, str) for part in message["fallback"])
        )

    async def _section_images(
        self, section: dict[str, Any], max_len: int
    ) -> list[str | dict[str, Any]]:
        if (
            section["key"] == "60s"
            and self._cfg_int("news60s_limit", 0) == 0
            and self._cfg_bool("news60s_tip", True)
        ):
            try:
                path = section.get("original_image") or await self._fetch_news_image()
                return [
                    {
                        "type": "image",
                        "path": path,
                        "fallback": split_text(section["text"], max_len),
                    }
                ]
            except Exception as e:
                logger.warning("[每日资讯] 60s 原图获取失败，改用本地卡片：%s", e)
        covers = None
        if section["key"] == "epic" and self._cfg_bool("epic_covers", True):
            covers = await self._fetch_epic_covers()
        pages = await asyncio.to_thread(
            render_cards,
            section["text"],
            section["key"],
            self._media_dir,
            show_footer=self._cfg_bool("show_footer", True),
            covers=covers,
        )
        messages: list[str | dict[str, Any]] = []
        for page in pages:
            messages.append(
                {
                    "type": "image",
                    "path": page["path"],
                    "fallback": split_text(page["text"], max_len),
                }
            )
            if self._cfg_bool("image_link_text", True) and page.get("links"):
                messages.extend(split_text("相关链接\n\n" + "\n\n".join(page["links"]), max_len))
        return messages

    async def _fetch_news_image(self) -> str:
        """优先采用 JSON 中的 image，缺少该字段时使用官方 image-proxy 编码。"""
        api = self._cfg_str("news60s_api", DEFAULT_60S_API) or DEFAULT_60S_API
        url = self._news_image_url.get(self._cache_key("60s")) or str(
            httpx.URL(api).copy_set_param("encoding", "image-proxy")
        )
        cache_key = self._now().date().isoformat() + url
        return await self._download_image(url, cache_key)

    async def _fetch_epic_covers(self) -> dict[str, str]:
        """封面只在图片模式下载；逐个获取并复用成功缓存和失败冷却。"""
        covers = {}
        for identity, url in self._epic_covers.get(self._cache_key("epic"), {}).items():
            try:
                name = await self._download_image(url, "epic:" + url, cover=True)
                covers[identity] = str(self._media_dir / name)
            except Exception as e:
                logger.warning("[每日资讯] Epic 封面获取失败，使用占位卡片：%s", e)
        return covers

    async def _download_image(self, url: str, cache_key: str, *, cover: bool = False) -> str:
        async with self._http_locks.setdefault("image:" + cache_key, asyncio.Lock()):
            cached = self._downloaded_images.get(cache_key)
            if cached and (self._media_dir / cached).is_file():
                return cached
            if self._image_errors.get(cache_key, 0) > time.monotonic():
                raise RuntimeError("原图接口冷却中")
            try:
                host = httpx.URL(url).host
                if self._host_cooldowns.get(host, 0) > time.monotonic():
                    raise RuntimeError("上游请求冷却中")
                if self._client is None or self._client.is_closed:
                    self._client = httpx.AsyncClient(follow_redirects=True)
                async with self._client.stream(
                    "GET",
                    url,
                    timeout=self._cfg_int("request_timeout", 15, 3, 120),
                    headers={"User-Agent": f"astrbot-daily-digest/{PLUGIN_VERSION}"},
                ) as response:
                    if response.status_code in {429, 503}:
                        self._host_cooldowns[host] = time.monotonic() + max(
                            60, retry_after_seconds(response.headers.get("Retry-After", ""))
                        )
                    response.raise_for_status()
                    content = bytearray()
                    async for chunk in response.aiter_bytes():
                        content.extend(chunk)
                        if len(content) > 12 * 1024 * 1024:
                            raise ValueError("原图超过 12 MB")
                save = self._save_cover_image if cover else self._save_news_image
                name = await asyncio.to_thread(save, bytes(content))
                self._downloaded_images[cache_key] = name
                return name
            except Exception:
                self._image_errors[cache_key] = time.monotonic() + 300
                raise

    def _save_cover_image(self, content: bytes) -> str:
        return self._save_news_image(content, prefix="cover")

    def _save_news_image(self, content: bytes, *, prefix: str = "news") -> str:
        from PIL import Image as PillowImage

        with PillowImage.open(io.BytesIO(content)) as image:
            if image.width * image.height > 40_000_000:
                raise ValueError("原图像素过大")
            image.load()
            name = prefix + "-" + hashlib.sha256(content).hexdigest()[:32] + ".png"
            path = self._media_dir / name
            if not path.exists():
                with tempfile.NamedTemporaryFile(
                    dir=self._media_dir, suffix=".tmp", delete=False
                ) as file:
                    tmp = Path(file.name)
                    converted = image.convert("RGB")
                    if prefix == "cover":
                        converted.thumbnail((1200, 1200), PillowImage.Resampling.LANCZOS)
                    converted.save(file, format="PNG", optimize=True)
                try:
                    tmp.replace(path)
                finally:
                    tmp.unlink(missing_ok=True)
        return name

    def _image_component(self, message: dict[str, Any]):
        name = message["path"]
        if Path(name).name != name:
            raise ValueError("图片缓存路径异常")
        return Image.fromBytes((self._media_dir / name).read_bytes())

    # ------------------------------------------------------------------
    # 发送
    # ------------------------------------------------------------------
    async def _send_messages(
        self,
        umo: str,
        messages: list[str | dict[str, Any]],
        meta: dict[str, Any] | None = None,
        *,
        run: dict[str, Any] | None = None,
        event: AstrMessageEvent | None = None,
    ) -> bool:
        meta = meta or {}
        at_all = self._cfg_bool("at_all", False)
        adapter = str(meta.get("platform") or "")
        session_type = str(meta.get("type") or "")
        use_at = at_all and adapter == "aiocqhttp" and session_type == "group" and event is None

        # 框架仅报告是否找到适配器；先检查公开的主动消息能力。
        manager = getattr(self.context, "platform_manager", None)
        for platform in getattr(manager, "platform_insts", []) if event is None else []:
            info = platform.meta()
            if (
                info.id == umo.split(":", 1)[0]
                and getattr(info, "support_proactive_message", True) is False
            ):
                logger.error("[每日资讯] 平台 %s 不支持主动消息", info.id)
                return False
            if info.id == umo.split(":", 1)[0] and getattr(info, "name", "") == "qq_official":
                parts = umo.split(":", 2)
                scenes = getattr(platform, "_session_scene", None)
                ids = getattr(platform, "_session_last_message_id", None)
                # 已核对 4.29.4：缺少群场景/被动消息缓存时适配器会静默跳过发送。
                if (
                    parts[1] == "GroupMessage"
                    and isinstance(scenes, dict)
                    and isinstance(ids, dict)
                ):
                    session_id = parts[2].rsplit("_", 1)[-1]
                    proactive = scenes.get(session_id) == "group" and getattr(
                        platform, "_allow_group_proactive_send", False
                    )
                    if not ids.get(session_id) and not proactive:
                        logger.error(
                            "[每日资讯] QQ 官方群会话未就绪，请先在目标群发送消息：%s", umo
                        )
                        return False

        start = 0
        if run is not None:
            progress = run.setdefault("progress", {})
            value = progress.get(umo, 0)
            start = value if isinstance(value, int) and 0 <= value <= len(messages) else 0

        if run is not None and not isinstance(run.get("fallback_progress"), dict):
            run["fallback_progress"] = {}
        fallbacks = run["fallback_progress"].setdefault(umo, {}) if run is not None else {}
        for index, message in enumerate(messages):
            if index < start:
                continue
            if run is not None and umo not in self._all_targets():
                return True

            def make_chain(index=index):
                chain = MessageChain()
                if use_at and index == 0:
                    chain.chain.append(At(qq="all"))
                return chain

            fallback = fallbacks.get(str(index))
            sent = False
            if isinstance(message, dict) and fallback is None:
                try:
                    chain = make_chain()
                    chain.chain.append(self._image_component(message))
                    sent = await self._deliver_chain(umo, chain, event=event)
                except Exception as e:
                    logger.warning("[每日资讯] 图片不可用，回退文字：%s", e)
                if not sent:
                    # 先保存进入回退模式，避免文字发送一半后重启又发图片。
                    fallback = {"next": 0}
                    fallbacks[str(index)] = fallback
                    if run is not None:
                        await self._save_state()
            if not sent:
                parts = message["fallback"] if isinstance(message, dict) else [message]
                next_part = fallback.get("next", 0) if isinstance(fallback, dict) else 0
                for part_index in range(next_part, len(parts)):
                    if run is not None and umo not in self._all_targets():
                        return True
                    chain = make_chain() if part_index == 0 else MessageChain()
                    chain.message(parts[part_index])
                    if not await self._deliver_chain(umo, chain, event=event):
                        return False
                    if isinstance(fallback, dict):
                        fallback["next"] = part_index + 1
                        if run is not None:
                            await self._save_state()
                sent = True
            if not sent:
                return False
            if run is not None:
                # 必须在下一个 await / 下一个目标前落盘，取消任务也能保留进度。
                run["progress"][umo] = index + 1
                await self._save_state()
            if index < len(messages) - 1:
                await asyncio.sleep(0.6)
        return True

    async def _deliver_chain(
        self, umo: str, chain: MessageChain, *, event: AstrMessageEvent | None = None
    ) -> bool:
        last_error = None
        for attempt in range(SEND_RETRIES + 1):
            try:
                if event is not None:
                    await event.send(chain)
                else:
                    result = await self.context.send_message(umo, chain)
                    if result is None:
                        logger.error("[每日资讯] 找不到会话对应的平台：%s", umo)
                        return False
                    if result is False:
                        raise RuntimeError("平台拒绝发送")
                return True
            except Exception as e:
                last_error = e
                if attempt < SEND_RETRIES:
                    await asyncio.sleep(SEND_RETRY_DELAY)
        logger.warning("[每日资讯] 发送到 %s 失败：%s", umo, last_error)
        return False

    async def _reply_messages(self, event: AstrMessageEvent, messages: list):
        for message in messages:
            if isinstance(message, str):
                yield event.plain_result(message)
            elif not await self._send_messages(event.unified_msg_origin, [message], event=event):
                yield event.plain_result("❌ 图片和备用文字均发送失败，请稍后重试。")

    # ------------------------------------------------------------------
    # 指令
    # ------------------------------------------------------------------
    @filter.command("资讯", alias={"今日资讯", "每日资讯"})
    async def cmd_digest(self, event: AstrMessageEvent):
        """立即获取完整的每日资讯。"""
        self._ensure_scheduler()
        try:
            messages = await self._build_digest()
        except Exception as e:
            yield event.plain_result(f"❌ 获取资讯失败：{truncate(str(e), 160)}")
            return
        async for reply in self._reply_messages(event, messages):
            yield reply

    @filter.command("60s", alias={"60秒", "新闻60秒"})
    async def cmd_60s(self, event: AstrMessageEvent):
        """只看 60 秒读懂世界。"""
        self._ensure_scheduler()
        try:
            messages = await self._build_digest("60s")
        except Exception as e:
            yield event.plain_result(f"❌ 获取 60 秒新闻失败：{truncate(str(e), 160)}")
            return
        async for reply in self._reply_messages(event, messages):
            yield reply

    @filter.command("aihot", alias={"AI热榜", "AIHOT", "热榜"})
    async def cmd_aihot(self, event: AstrMessageEvent):
        """只看 AI HOT 热榜。"""
        self._ensure_scheduler()
        try:
            messages = await self._build_digest("aihot_hot")
        except Exception as e:
            yield event.plain_result(f"❌ 获取 AI HOT 热榜失败：{truncate(str(e), 160)}")
            return
        async for reply in self._reply_messages(event, messages):
            yield reply

    @filter.command("金价", alias={"今日金价", "gold"})
    async def cmd_gold(self, event: AstrMessageEvent):
        """只看今日金价。"""
        self._ensure_scheduler()
        try:
            messages = await self._build_digest("gold")
        except Exception as e:
            yield event.plain_result(f"❌ 获取今日金价失败：{truncate(str(e), 160)}")
            return
        async for reply in self._reply_messages(event, messages):
            yield reply

    @filter.command("epic", alias={"EPIC", "Epic限免", "epic限免", "免费游戏"})
    async def cmd_epic(self, event: AstrMessageEvent):
        """查询 Epic 当前和即将限免的游戏。"""
        self._ensure_scheduler()
        try:
            messages = await self._build_digest("epic")
        except Exception as e:
            yield event.plain_result(f"❌ 获取 Epic 限免失败：{truncate(str(e), 160)}")
            return
        async for reply in self._reply_messages(event, messages):
            yield reply

    @filter.command("订阅资讯", alias={"订阅推送"})
    async def cmd_subscribe(self, event: AstrMessageEvent):
        """订阅本会话的每日资讯推送。"""
        self._ensure_scheduler()
        umo = event.unified_msg_origin
        meta = self._session_meta(event)
        try:
            await self._set_subscription(umo, {**meta, "subscribed_at": self._now().isoformat()})
        except OSError as e:
            logger.error("[每日资讯] 保存订阅失败：%s", e)
            yield event.plain_result("❌ 订阅保存失败，请检查数据目录的写入权限和磁盘空间。")
            return

        times = "、".join(self._push_times())
        if times:
            note = ""
            if meta.get("platform") == "qq_official" and meta.get("type") == "group":
                note = (
                    "\n⚠️ QQ 官方机器人的群主动推送受平台权限与 AstrBot 配置限制，"
                    "若定时收不到，请用 /资讯 手动获取。"
                )
            yield event.plain_result(
                f"✅ 订阅成功！\n"
                f"本会话将在每天 {times}（{self._cfg_str('timezone', DEFAULT_TIMEZONE)}）"
                f"收到每日资讯：\n{self._enabled_names()}\n"
                f"发送 /取消订阅资讯 可随时退订。{note}"
            )
        else:
            yield event.plain_result(
                "✅ 订阅成功！\n"
                "不过管理员还没有配置推送时间（push_times），暂时不会自动推送。\n"
                "可先使用 /资讯 手动获取。"
            )

    @filter.command("取消订阅资讯", alias={"退订资讯", "取消订阅"})
    async def cmd_unsubscribe(self, event: AstrMessageEvent):
        """取消本会话的每日资讯推送。"""
        umo = event.unified_msg_origin
        if umo in self._all_targets():
            try:
                await self._set_subscription(umo, {"disabled": True})
            except OSError as e:
                logger.error("[每日资讯] 保存退订失败：%s", e)
                yield event.plain_result("❌ 退订保存失败，原订阅仍生效，请检查数据目录。")
                return
            yield event.plain_result("✅ 已取消订阅，本会话不会再收到每日资讯推送。")
        else:
            yield event.plain_result("ℹ️ 本会话当前没有订阅每日资讯。")

    def _reset_names(self, umo: str) -> str:
        products = self._resets.get(umo, {})
        return "、".join(v for k, v in resets.PRODUCTS.items() if k in products) or "未订阅"

    def _change_resets(self, event: AstrMessageEvent, subscribe: bool) -> str:
        umo = event.unified_msg_origin
        keys = resets.parse_products(event.message_str)
        if not keys:
            return "请选择 Codex、Antigravity、Claude、Grok Bot 或全部，多个用空格分隔。"
        products = self._resets.get(umo, {}).copy()
        for key in keys:
            if subscribe:
                products.setdefault(key, {"since": self._now().timestamp()})
            else:
                products.pop(key, None)
        try:
            self._save_resets(umo, products)
        except OSError as e:
            logger.error("[每日资讯] 保存重置订阅失败：%s", e)
            return "重置订阅保存失败，原设置未变。请检查数据目录后重试。"
        if not products:
            return "本会话已关闭所有 AI 重置提醒。"
        return f"本会话已订阅 AI 重置提醒：{self._reset_names(umo)}。每 10 分钟检查一次。"

    @filter.command("订阅重置", alias={"订阅AI重置"})
    async def cmd_subscribe_resets(self, event: AstrMessageEvent):
        """订阅本会话的 AI 额度重置和发卡消息。"""
        self._ensure_scheduler()
        yield event.plain_result(self._change_resets(event, True))

    @filter.command("取消订阅重置", alias={"退订重置", "取消订阅AI重置"})
    async def cmd_unsubscribe_resets(self, event: AstrMessageEvent):
        """取消本会话的部分或全部 AI 重置提醒。"""
        yield event.plain_result(self._change_resets(event, False))

    @filter.command("订阅状态", alias={"我的订阅", "资讯订阅"})
    async def cmd_status(self, event: AstrMessageEvent):
        """查看本会话的订阅状态。"""
        umo = event.unified_msg_origin
        subscribed = umo in self._all_targets()
        times = "、".join(self._push_times()) or "未配置"
        total = len(self._all_targets())
        status = "✅ 已订阅" if subscribed else "❌ 未订阅"
        yield event.plain_result(
            f"{status} 每日资讯\n"
            f"推送时间：{times}（{self._cfg_str('timezone', DEFAULT_TIMEZONE)}）\n"
            f"推送内容：{self._enabled_names()}\n"
            f"每日资讯推送目标：{total} 个\n"
            f"AI 重置提醒：{self._reset_names(umo)}\n"
            f"本会话标识：{umo}\n"
            f"{'发送 /取消订阅资讯 可退订' if subscribed else '发送 /订阅资讯 立即订阅'}"
        )

    @filter.command("资讯帮助", alias={"资讯指令"})
    async def cmd_help(self, event: AstrMessageEvent):
        """查看每日资讯插件指令。"""
        yield event.plain_result(
            "📖 每日资讯指令\n"
            "/资讯 —— 立即获取完整日报\n"
            "/60s —— 只看 60 秒新闻\n"
            "/aihot —— 只看 AI HOT 热榜\n"
            "/金价 —— 只看今日金价\n"
            "/epic —— Epic 当前及即将限免游戏\n"
            "/订阅资讯 —— 本会话订阅每日推送\n"
            "/取消订阅资讯 —— 取消每日资讯\n"
            "/订阅重置 [产品] —— Codex、Antigravity、Claude、Grok Bot，省略则全部订阅\n"
            "/退订重置 [产品] —— 省略产品则取消全部重置提醒\n"
            "/订阅状态 —— 查看订阅状态\n"
            "/资讯帮助 —— 显示本帮助\n\n"
            "管理员：/推送资讯 立即向所有订阅目标推送一次"
        )

    @filter.permission_type(filter.PermissionType.ADMIN)
    @filter.command("推送资讯", alias={"手动推送"})
    async def cmd_push_now(self, event: AstrMessageEvent):
        """管理员：立即向所有订阅目标推送一次。"""
        self._ensure_scheduler()
        targets = self._all_targets()
        if not targets:
            yield event.plain_result("ℹ️ 当前没有任何订阅目标，请先让大家发送 /订阅资讯。")
            return
        try:
            messages = await self._build_digest()
        except Exception as e:
            yield event.plain_result(f"❌ 构建日报失败：{truncate(str(e), 160)}")
            return

        async with self._push_lock:
            ok = 0
            failed: list[str] = []
            for umo, meta in targets.items():
                if await self._send_messages(umo, messages, meta):
                    ok += 1
                else:
                    failed.append(umo)
                await asyncio.sleep(0.8)

        text = f"✅ 手动推送完成：成功 {ok} 个，失败 {len(failed)} 个。"
        if failed:
            text += "\n失败目标：\n" + "\n".join(failed[:5])
        yield event.plain_result(text)

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    @filter.on_astrbot_loaded()
    async def _on_astrbot_loaded(self):
        """AstrBot 启动完成后确保调度协程已运行。"""
        self._ensure_scheduler()

    async def terminate(self) -> None:
        """插件卸载 / 停用时取消后台任务。"""
        self._stopping = True
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        if self._reset_task:
            self._reset_task.cancel()
            try:
                await self._reset_task
            except asyncio.CancelledError:
                pass
            self._reset_task = None
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        logger.info("[每日资讯] 已卸载")
