"""Epic 限免促销解析，不把普通折扣或已经结束的活动列为可领取。"""

from datetime import datetime
from urllib.parse import quote, urlsplit


def cover_url(game: dict) -> str | None:
    """优先使用官方竖版封面，缺少时再选择横版；拒绝非官方图源。"""
    images = game.get("keyImages")
    if not isinstance(images, list):
        return None
    priorities = {
        name: index
        for index, name in enumerate(
            (
                "OfferImageTall",
                "DieselGameBoxTall",
                "DieselStoreFrontTall",
                "Thumbnail",
                "OfferImageWide",
                "DieselStoreFrontWide",
                "DieselGameBox",
            )
        )
    }
    candidates = []
    for image in images:
        if not isinstance(image, dict) or not isinstance(image.get("url"), str):
            continue
        try:
            parsed = urlsplit(image["url"])
            host = parsed.hostname or ""
        except ValueError:
            continue
        if parsed.scheme != "https" or not any(
            host == domain or host.endswith("." + domain)
            for domain in ("epicgames.com", "epicgamescdn.com", "unrealengine.com")
        ):
            continue
        kind = image.get("type")
        candidates.append(
            (priorities.get(kind, 100) if isinstance(kind, str) else 100, image["url"])
        )
    return min(candidates, key=lambda item: item[0])[1] if candidates else None


def _date(value):
    if not isinstance(value, str):
        raise TypeError("促销日期缺失")
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("促销日期缺少时区")
    return result


def parse_promotions(data: dict, now: datetime) -> tuple[list[dict], list[dict]]:
    try:
        elements = data["data"]["Catalog"]["searchStore"]["elements"]
    except (KeyError, TypeError):
        raise ValueError("Epic 返回数据结构异常") from None
    if not isinstance(elements, list):
        raise TypeError("Epic 游戏列表格式异常")
    if now.tzinfo is None:
        raise ValueError("查询时间必须包含时区")
    current, upcoming, seen = [], [], set()
    for game in elements:
        if not isinstance(game, dict) or not isinstance(game.get("promotions"), dict):
            continue
        title = game.get("title")
        if not isinstance(title, str) or not title.strip():
            continue
        mappings = (
            (game.get("catalogNs") or {}).get("mappings", [])
            if isinstance(game.get("catalogNs"), dict)
            else []
        )
        slug = (
            next(
                (m.get("pageSlug") for m in mappings if isinstance(m, dict) and m.get("pageSlug")),
                None,
            )
            if isinstance(mappings, list)
            else None
        )
        slug = slug or game.get("productSlug") or game.get("urlSlug")
        link = "https://store.epicgames.com/zh-CN/free-games"
        if isinstance(slug, str) and slug.strip():
            slug = slug.removesuffix("/home").strip("/")
            link = "https://store.epicgames.com/zh-CN/p/" + quote(slug, safe="/-._~")
        price = game.get("price")
        total = price.get("totalPrice", {}) if isinstance(price, dict) else {}
        total = total if isinstance(total, dict) else {}
        formatted = total.get("fmtPrice")
        original = formatted.get("originalPrice") if isinstance(formatted, dict) else None
        for field, target in (
            ("promotionalOffers", current),
            ("upcomingPromotionalOffers", upcoming),
        ):
            groups = game["promotions"].get(field)
            if not isinstance(groups, list):
                continue
            for group in groups:
                offers = group.get("promotionalOffers") if isinstance(group, dict) else None
                if not isinstance(offers, list):
                    continue
                for offer in offers:
                    if not isinstance(offer, dict):
                        continue
                    discount = offer.get("discountSetting")
                    if (
                        not isinstance(discount, dict)
                        or type(discount.get("discountPercentage")) is not int
                        or discount["discountPercentage"] != 0
                    ):
                        continue
                    try:
                        start, end = _date(offer.get("startDate")), _date(offer.get("endDate"))
                    except (ValueError, TypeError):
                        continue
                    if end <= start:
                        continue
                    if target is current:
                        if not start <= now < end or total.get("discountPrice", 0) != 0:
                            continue
                    elif start <= now:
                        continue
                    identity = (
                        str(game.get("namespace")),
                        str(game.get("id") or title),
                        start,
                        end,
                        field,
                    )
                    if identity in seen:
                        continue
                    seen.add(identity)
                    target.append(
                        {
                            "title": title.strip(),
                            "start": start,
                            "end": end,
                            "original_price": original,
                            "url": link,
                            "cover_url": cover_url(game),
                        }
                    )
    current.sort(key=lambda g: (g["end"], g["title"]))
    upcoming.sort(key=lambda g: (g["start"], g["title"]))
    return current, upcoming
