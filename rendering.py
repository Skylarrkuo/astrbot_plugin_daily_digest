"""离线中文资讯卡片：按内容类型排版，文字备份与可点击链接单独保存。"""

import hashlib
import math
import re
import tempfile
from pathlib import Path

FONT_PATH = Path(__file__).parent / "assets/fonts/NotoSansCJKsc-Regular.otf"
WIDTH, MAX_HEIGHT = 1080, 2400
THEMES = {
    "60s": ("60 秒读懂世界", "世界新闻 · 每日速览", "60 秒读懂世界", "#4c67ba"),
    "aihot_hot": ("AI 热榜", "AIHOT · 按热度排序", "AIHOT / aihot.news", "#4c67ba"),
    "aihot_selected": ("AI 精选", "AIHOT · 近 24 小时", "AIHOT / aihot.news", "#367d78"),
    "gold": ("今日金价", "交易所与期货 · 参考行情", "东方财富 / 价格仅供参考", "#916b28"),
    "epic": (
        "Epic 免费游戏",
        "本周可领取 · 下期预告",
        "Epic Games Store / 以商店活动为准",
        "#4c67ba",
    ),
}
INK, MUTED, BG = "#1d2c43", "#65758b", "#edf1f7"
URL_RE = re.compile(r"https?://[^\s]+")


def clean_text(text: str) -> str:
    return re.sub(r"[\U00010000-\U0010ffff\u2600-\u27bf\ufe0f]", "", text).strip()


def wrap_line(text, font, width: int) -> list[str]:
    """按实际字宽折行，避免中文标点单独出现在下一行。"""
    lines, current = [], ""
    for char in text:
        if current and font.getlength(current + char) > width:
            word = (
                re.search(r"[A-Za-z0-9]+$", current) if char.isascii() and char.isalnum() else None
            )
            if word and word.start() > 0 and font.getlength(word[0] + char) <= width:
                lines.append(current[: word.start()].rstrip())
                current = word[0] + char
            elif char in "，。；：！？、）》】」』,.!?;:)»" and len(current) > 1:
                lines.append(current[:-1])
                current = current[-1] + char
            else:
                lines.append(current)
                current = char
        else:
            current += char
    if current:
        lines.append(current)
    return lines


def _entries(text: str, key: str) -> tuple[list[dict], str]:
    raw = text.splitlines()
    entries, current, group, region = [], None, "当前可领取", ""
    for line in raw[1:]:
        if not line.strip() or line.startswith("来源："):
            continue
        if line in {"当前可领取", "即将免费"}:
            group = line
            current = None
            continue
        if line.startswith("地区："):
            region = (
                line.replace("地区：", "")
                .replace(" · 时间：", " / ")
                .replace("Asia/Shanghai", "北京时间")
            )
            continue
        match = re.match(r"^(\d+)\.\s*(.+)$", line)
        if match or line.startswith("• "):
            current = {
                "title": match[2] if match else line[2:],
                "rank": match[1] if match else "",
                "lines": [],
                "raw": [line],
                "group": group,
            }
            entries.append(current)
        elif current is not None and line.startswith("   "):
            current["lines"].append(line)
            current["raw"].append(line)
        else:
            current = {
                "title": clean_text(line),
                "rank": "",
                "lines": [],
                "raw": [line],
                "group": group,
            }
            entries.append(current)
    if not entries:
        entries = [{"title": "暂无更多内容", "rank": "", "lines": [], "raw": [], "group": group}]
    return entries, region


def render_cards(
    text: str,
    key: str,
    directory: Path,
    *,
    show_footer: bool = True,
    covers: dict[str, str] | None = None,
) -> list[dict]:
    from PIL import Image, ImageDraw, ImageFont, ImageOps

    heading, subtitle, source, accent = THEMES[key]
    fonts = {
        name: ImageFont.truetype(str(FONT_PATH), size)
        for name, size in {
            "title": 57,
            "headline": 36,
            "body": 29,
            "meta": 25,
            "label": 23,
            "number": 36,
            "price": 68,
            "date": 26,
        }.items()
    }
    entries, region = _entries(text, key)
    if region:
        subtitle = region
    match = re.search(r"(?:\d{4}-)?(\d{2})-(\d{2})", text.splitlines()[0] if text else "")
    date = f"{match[1]}.{match[2]}" if match else "每日更新"
    header, footer, gap = 245, 100, 20
    capacity = MAX_HEIGHT - header - footer
    layouts = []
    for entry in entries:
        urls = list(dict.fromkeys(URL_RE.findall("\n".join(entry["raw"]))))
        flow = []
        cover_layout = key == "epic" and bool(entry["rank"]) and covers is not None
        width = 650 if cover_layout else WIDTH - (236 if entry["rank"] else 180)
        for row in wrap_line(clean_text(entry["title"]), fonts["headline"], width):
            flow.append(("headline", row, 54))
        if key == "gold":
            gold = re.match(r"(.+?)：\s*([\d,.]+)\s*(.*)", entry["title"])
            if gold:
                tail = gold[3]
                stamp = re.search(r"（行情 ([^）]+)）", tail)
                change = re.search(r"([▲▼])\s*([\d.]+)%", tail)
                unit = re.split(r"[▲▼（]|持平", tail)[0].strip()
                layouts.append(
                    {
                        "kind": "gold",
                        "entry": entry,
                        "height": 250,
                        "urls": urls,
                        "name": gold[1],
                        "price": gold[2],
                        "unit": unit,
                        "stamp": stamp[1] if stamp else "时间以行情源为准",
                        "change": (change[1], change[2]) if change else None,
                    }
                )
                continue
        epic_height = max(416, len(flow) * 54 + 280) if cover_layout else len(flow) * 54 + 222
        if key == "epic" and entry["rank"] and epic_height <= capacity:
            fields = {}
            for line in entry["lines"]:
                field = re.match(r"\s*(开始|截止|领取截止|原价)：(.*)", line)
                if field:
                    fields[field[1]] = field[2].strip()
            layouts.append(
                {
                    "kind": "epic",
                    "entry": entry,
                    "flow": flow,
                    "urls": urls,
                    "fields": fields,
                    "height": epic_height,
                    "cover_layout": cover_layout,
                    "cover": next(
                        (
                            covers[candidate]
                            for url in urls
                            for candidate in (f"{entry['title']}\n{url}", url)
                            if candidate in covers
                        ),
                        None,
                    )
                    if covers
                    else None,
                }
            )
            continue
        for line in entry["lines"]:
            cleaned = URL_RE.sub("", line).strip(" └·")
            cleaned = re.sub(r"（(?:网页|RSS|网页内嵌数据)）", "", cleaned).strip(" ·")
            if not cleaned:
                continue
            kind = "meta" if line.lstrip().startswith("└") else "body"
            height = 38 if kind == "meta" else 46
            flow.append(("space", "", 12))
            flow.extend((kind, row, height) for row in wrap_line(cleaned, fonts[kind], width))
        chunk, used, split_entry = [], 0, False
        for row in flow:
            if chunk and used + row[2] + 64 > capacity:
                layouts.append(
                    {
                        "kind": "news",
                        "entry": entry,
                        "flow": chunk,
                        "height": used + 64,
                        "urls": [],
                        "continued": True,
                    }
                )
                split_entry = True
                chunk, used = [], 0
            chunk.append(row)
            used += row[2]
        layouts.append(
            {
                "kind": "news",
                "entry": entry,
                "flow": chunk,
                "height": used + 64,
                "urls": urls,
                "continued": split_entry,
            }
        )

    total_height = sum(item["height"] for item in layouts) + gap * max(0, len(layouts) - 1)
    page_count = max(1, math.ceil(total_height / capacity))
    if key in {"60s", "aihot_hot", "aihot_selected"}:
        page_count = max(page_count, math.ceil(len(layouts) / 5))
    target_count = math.ceil(len(layouts) / page_count)
    pages, page, used = [], [], 0
    for layout in layouts:
        if page and (len(page) >= target_count or used + layout["height"] > capacity):
            pages.append(page)
            page, used = [], 0
        page.append(layout)
        used += layout["height"] + gap
    if page:
        pages.append(page)
    directory.mkdir(parents=True, exist_ok=True)
    output = []
    for page_index, page in enumerate(pages):
        height = header + sum(item["height"] for item in page) + gap * (len(page) - 1) + footer
        canvas = Image.new("RGB", (WIDTH, height), BG)
        draw = ImageDraw.Draw(canvas)

        def label(x, y, value, font="body", fill=INK, draw=draw):
            draw.text((x, y), value, font=fonts[font], fill=fill, anchor="lt")

        logo = Path(__file__).parent / "logo.png"
        if logo.is_file():
            with Image.open(logo) as icon:
                icon = icon.convert("RGBA").resize((44, 44), Image.Resampling.LANCZOS)
                canvas.paste(icon, (52, 44), icon)
        label(111, 52, "每日资讯", "label", MUTED)
        draw.rounded_rectangle((WIDTH - 208, 42, WIDTH - 52, 92), radius=12, fill="white")
        label(WIDTH - 180, 54, date, "date", accent)
        label(52, 115, heading, "title")
        label(55, 193, subtitle, "meta", MUTED)
        y, backup, links = header, [], []
        for item in page:
            entry, card_h = item["entry"], item["height"]
            draw.rounded_rectangle((40, y, WIDTH - 40, y + card_h), radius=20, fill="white")
            if item["kind"] == "gold":
                label(76, y + 30, item["name"], "body")
                label(76, y + 91, item["price"], "price")
                price_w = fonts["price"].getlength(item["price"])
                label(93 + price_w, y + 124, item["unit"], "meta", MUTED)
                symbol, value = item["change"] or ("", "持平")
                color = "#c25051" if symbol == "▲" else "#207d69" if symbol == "▼" else MUTED
                tint = "#fff0f0" if symbol == "▲" else "#eaf6f0" if symbol == "▼" else BG
                draw.rounded_rectangle(
                    (WIDTH - 265, y + 99, WIDTH - 76, y + 157), radius=12, fill=tint
                )
                label(
                    WIDTH - 247, y + 115, f"{symbol} {value}{'%' if symbol else ''}", "meta", color
                )
                label(78, y + 202, "行情时间  " + item["stamp"], "label", MUTED)
            elif item["kind"] == "epic":
                active = entry["group"] == "当前可领取"
                color, tint = ("#207d69", "#eaf6f0") if active else (accent, "#edf1ff")
                x = 354 if item["cover_layout"] else 76
                if item["cover_layout"]:
                    cover_size = (240, 360)
                    thumb = Image.new("RGB", cover_size, "#e8edf5")
                    cover_loaded = False
                    if item["cover"]:
                        try:
                            with Image.open(item["cover"]) as cover:
                                thumb = ImageOps.fit(
                                    cover.convert("RGB"), cover_size, Image.Resampling.LANCZOS
                                )
                                cover_loaded = True
                        except (OSError, ValueError):
                            pass
                    mask = Image.new("L", cover_size, 0)
                    ImageDraw.Draw(mask).rounded_rectangle((0, 0, 239, 359), radius=14, fill=255)
                    canvas.paste(thumb, (76, y + 28), mask)
                    if not cover_loaded:
                        label(111, y + 168, "EPIC", "headline", "#91a0b5")
                        label(125, y + 222, "封面暂缺", "label", MUTED)
                draw.rounded_rectangle((x, y + 27, x + 143, y + 69), radius=10, fill=tint)
                label(x + 19, y + 36, "正在免费" if active else "即将免费", "label", color)
                ty = y + 91
                for _, row, row_h in item["flow"]:
                    label(x, ty, row, "headline")
                    ty += row_h
                fields = item["fields"]
                if item["cover_layout"]:
                    label(x, ty + 15, "开始", "label", MUTED)
                    label(
                        x + 89,
                        ty + 13,
                        fields.get("开始", "以商店为准"),
                        "body",
                        color if not active else INK,
                    )
                    label(x, ty + 66, "截止", "label", MUTED)
                    label(
                        x + 89,
                        ty + 64,
                        fields.get("领取截止") or fields.get("截止") or "以商店为准",
                        "body",
                        color if active else INK,
                    )
                    label(
                        x,
                        ty + 119,
                        "原价  " + fields.get("原价", "以商店为准")
                        if active
                        else "Epic Games Store",
                        "label",
                        MUTED,
                    )
                else:
                    primary = (
                        (fields.get("领取截止") or fields.get("截止"))
                        if active
                        else fields.get("开始")
                    )
                    label(77, ty + 15, "领取截止" if active else "开放领取", "label", MUTED)
                    label(230, ty + 13, primary or "以商店为准", "body", color)
                    detail = (
                        "原价  " + fields.get("原价", "以商店为准")
                        if active
                        else "截止  " + fields.get("截止", "以商店为准")
                    )
                    label(77, ty + 64, detail, "label", MUTED)
            else:
                x = 76
                if entry["rank"]:
                    number = entry["rank"].zfill(2)
                    label(
                        73,
                        y + 33,
                        number,
                        "number",
                        accent if int(entry["rank"]) <= 3 else "#91a0b5",
                    )
                    x = 151
                ty = y + 31
                for kind, row, row_h in item["flow"]:
                    if kind != "space":
                        label(x, ty, row, kind, MUTED if kind == "meta" else INK)
                    ty += row_h
            if item.get("continued"):
                fragment = "\n".join(row for kind, row, _ in item["flow"] if kind != "space")
                if item["urls"]:
                    fragment += "\n" + "\n".join(item["urls"])
                backup.append(fragment)
            else:
                raw_backup = "\n".join(entry["raw"]) or entry["title"]
                if key == "epic":
                    raw_backup = entry["group"] + "\n" + raw_backup
                backup.append(raw_backup)
            for url in item["urls"]:
                links.append(f"{clean_text(entry['title'])}\n{url}")
            y += card_h + gap
        if show_footer:
            label(53, height - 59, source, "label", MUTED)
        page_label = f"{page_index + 1} / {len(pages)}"
        draw.text(
            (WIDTH - 53, height - 59), page_label, font=fonts["label"], fill=MUTED, anchor="rt"
        )
        fallback = clean_text(text.splitlines()[0]) + "\n\n" + "\n\n".join(backup)
        if region:
            fallback = region + "\n" + fallback
        if show_footer:
            fallback += "\n\n来源：" + source
        digest = hashlib.sha256(canvas.tobytes()).hexdigest()[:32]
        path = directory / f"card-{digest}.png"
        if not path.exists():
            with tempfile.NamedTemporaryFile(dir=directory, suffix=".tmp", delete=False) as file:
                tmp = Path(file.name)
                canvas.save(file, format="PNG", optimize=True)
            try:
                tmp.replace(path)
            finally:
                tmp.unlink(missing_ok=True)
        output.append({"path": path.name, "text": fallback, "links": links})
    return output
