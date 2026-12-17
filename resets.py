"""AI HOT 重置监控。每个产品只取一次快照，按会话记录发送进度。"""

import re
from datetime import datetime

PRODUCTS = {
    "codex": "Codex",
    "antigravity": "Antigravity",
    "claude": "Claude",
    "grok-bot": "Grok Bot",
}
STATUS = {
    "announced": "预告",
    "in_progress": "陆续生效中",
    "confirmed": "已确认",
    "expired_unconfirmed": "预计时间已过，尚未确认",
    "likely_completed": "可能已完成，尚未确认",
}


def parse_products(message: str) -> set[str]:
    parts = message.strip().split(maxsplit=1)
    if len(parts) < 2 or parts[1].lower() in ("全部", "all"):
        return set(PRODUCTS)
    arg = re.sub(r"grok[ _-]*bot\b", "grok-bot", parts[1].lower())
    names = {"grok-bot" if x == "grok" else x for x in re.split(r"[\s,，、]+", arg)}
    return names if names <= PRODUCTS.keys() else set()


def timestamp(value):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt.timestamp() if dt.tzinfo else None
    except (ValueError, OverflowError, OSError):
        return None


def updates(product: str, data: dict):
    """按事件更新时间区分预告、修订和确认。撤回后事件可能已从 events 消失。"""
    if not isinstance(data, dict) or not isinstance(data.get("events"), list):
        raise ValueError("重置接口缺少 events 列表")
    name = PRODUCTS[product]
    for event in data["events"]:
        if not isinstance(event, dict) or not event.get("id"):
            continue
        view = event.get("presentation") or {}
        if not isinstance(view, dict):
            continue
        status = view.get("status") or event.get("status")
        if status not in STATUS:
            continue
        label = event.get("displayLabel") or (
            "发重置卡" if event.get("type") == "reset_credit" else "额度重置"
        )
        lines = [f"【{name} · {STATUS[status]}】{label}"]
        if event.get("title"):
            lines.append(event["title"])
        if status == "confirmed":
            if event.get("confirmationBasis") == "receipt_review":
                lines.append("根据到账反馈核实，具体以你的账户为准。")
            if event.get("occurredOn"):
                lines.append(f"生效日期（北京时间）：{event['occurredOn']}")
        else:
            schedule = event.get("schedule") or {}
            if schedule.get("label"):
                lines.append("预告时间：" + schedule["label"])
        scope = view.get("audienceZh") or view.get("scopeLabel") or event.get("scope")
        lines.append("适用范围：" + (scope or "尚未说明"))
        lines.append(event.get("url") or f"https://aihot.news/{product}-reset")
        changed = event.get("updatedAt") or event.get("confirmedAt") or event.get("createdAt")
        identity = f"{event['id']}:{changed}:{event.get('status')}"
        yield identity, timestamp(changed), "\n".join(lines)

    for post in data.get("activities") or []:
        if not isinstance(post, dict) or post.get("action") != "withdraw" or not post.get("id"):
            continue
        text = post.get("text") or post.get("originalText") or ""
        yield (
            f"withdraw:{post['id']}",
            timestamp(post.get("publishedAt")),
            f"【{name} · 重置消息已撤回】\n{text[:500]}\n{post.get('url') or ''}",
        )
