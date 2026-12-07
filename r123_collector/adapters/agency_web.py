from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup

ADAPTER_VERSION = "agency_web_v2"

# Known global corporate HQ / placeholder hotlines that must NEVER be attributed to individual agents.
CORPORATE_HOTLINE_DIGITS = {
    "628113009817",   # Brighton HQ
    "6281198895388",  # Asia One HQ
    "6281234567890",  # Harcourts global placeholder
    "628191680188",   # Harcourts HQ
    "622127889777",   # Ray White HQ
    "623199005099",   # Winston HQ
    "6281229995487",  # GadingPro HQ
    "628983773111",   # One Realty HQ
    "628973223111",   # One Realty HQ
}


def _clean_digits(raw: str | None) -> str:
    d = re.sub(r"\D", "", str(raw or ""))
    if d.startswith("0062"):
        d = "62" + d[4:]
    elif d.startswith("620"):
        d = "62" + d[3:]
    elif d.startswith("0") and len(d) >= 9:
        d = "62" + d[1:]
    return d


def _is_usable_agent_phone(raw: str | None) -> bool:
    d = _clean_digits(raw)
    if len(d) < 9 or len(d) > 15:
        return False
    if not d.startswith("62"):
        return False
    return d not in CORPORATE_HOTLINE_DIGITS


def _filter_links_against_hotlines(links: list[dict[str, str]]) -> list[dict[str, str]]:
    kept: list[dict[str, str]] = []
    for lk in links:
        u = str(lk.get("url") or "")
        if any(h in re.sub(r"\D", "", u) for h in CORPORATE_HOTLINE_DIGITS):
            continue
        kept.append(lk)
    return kept


def _scrub_hotlines_from_text(text: str) -> str:
    out = text or ""
    for h in CORPORATE_HOTLINE_DIGITS:
        local = "0" + h[2:] if h.startswith("62") else h
        out = re.sub(rf"\+?{re.escape(h)}|{re.escape(local)}", "", out)
    return out


async def fetch_agency_directory_posts(url: str, timeout_sec: float = 35.0) -> dict[str, Any]:
    """Read a public brokerage/agency directory HTML or JSON API page into standard observation dicts."""
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8",
    }
    async with httpx.AsyncClient(timeout=timeout_sec, follow_redirects=True, headers=headers) as client:
        resp = await client.get(url)
        resp.raise_for_status()
        body = resp.text
        final_url = str(resp.url)
        content_type = (resp.headers.get("content-type") or "").lower()

    if "application/json" in content_type or urlparse(final_url).netloc.lower() == "newapi.propnex.id":
        return parse_agency_directory_json(body, final_url)
    return parse_agency_directory_html(body, final_url)


def _slugify(val: str, sep: str = "-") -> str:
    return re.sub(r"[^a-z0-9]+", sep, (val or "").strip().lower()).strip(sep)


def parse_agency_directory_json(raw_json: str, page_url: str) -> dict[str, Any]:
    """Parse verified public brokerage JSON API responses (e.g., PropNex Plus agent-search)."""
    data = json.loads(raw_json)
    host = urlparse(page_url).netloc.lower()
    messages: list[dict[str, Any]] = []

    if "propnex.id" in host:
        for item in data.get("data") or []:
            if not isinstance(item, dict):
                continue
            phone_raw = str(item.get("phone") or "").strip()
            if not _is_usable_agent_phone(phone_raw):
                continue
            actname = str(item.get("actname") or "").strip()
            bizname = str(item.get("bizname") or "").strip()
            name = actname or bizname
            if not name:
                continue
            branch = str(item.get("branch") or "").strip()
            address = str(item.get("address") or "").strip()
            email = str(item.get("email") or "").strip()
            title = str(item.get("active_title") or "Property Consultant").strip()
            listings_raw = item.get("active_listing")
            listing_count = int(listings_raw) if isinstance(listings_raw, (int, float)) or (isinstance(listings_raw, str) and listings_raw.isdigit()) else None
            aid = item.get("agent_hq_id") or item.get("agentid") or _slugify(name)
            branch_slug = _slugify(branch, sep="") or "indonesia"
            biz_slug = _slugify(bizname or name, sep="_") or str(aid)
            profile_url = f"https://propnexplus.com/{branch_slug}/{biz_slug}"
            clean_phone = _clean_digits(phone_raw)
            text = (
                f"Saya agen properti PropNex {branch} ({title}). "
                f"Dijual dan disewakan properti. Alamat: {address}. "
                f"Total Listing Aktif: {listing_count if listing_count is not None else 0}. "
                f"WA {clean_phone}" + (f" Email {email}" if email else "")
            )
            links = [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}]
            if email:
                links.append({"text": email, "url": f"mailto:{email}"})
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"propnex:{aid}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links,
                    "declared_listing_count": listing_count,
                }
            )

    return {
        "url": page_url,
        "title": f"JSON Directory ({host})",
        "visible_article_count": len(messages),
        "messages": messages,
        "discovered_groups": [],
    }


def _parse_brighton_html(html: str, page_url: str) -> list[dict[str, Any]]:
    chunks = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', html, re.S)
    if not chunks:
        return []
    joined = "".join(chunks).encode("utf-8").decode("unicode_escape", errors="ignore")
    dec = json.JSONDecoder()
    messages: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    pos = 0
    while True:
        idx = joined.find('"URLSegment":', pos)
        if idx == -1:
            break
        start = joined.rfind("{", max(0, idx - 450), idx)
        if start != -1:
            try:
                obj, end = dec.raw_decode(joined, start)
                if isinstance(obj, dict) and ("WAPhone" in obj or "Phone" in obj):
                    pos = end
                    aid = str(obj.get("ID") or obj.get("URLSegment") or "").strip()
                    if aid and aid in seen_ids:
                        continue
                    seen_ids.add(aid)

                    raw_phones = [obj.get("WAPhone"), obj.get("Phone"), obj.get("Telephone"), obj.get("WAPhone2")]
                    valid_phones: list[str] = []
                    for rp in raw_phones:
                        if _is_usable_agent_phone(rp):
                            cp = _clean_digits(rp)
                            if cp not in valid_phones:
                                valid_phones.append(cp)
                    if not valid_phones:
                        continue

                    name = str(obj.get("Name") or "").strip()
                    if not name:
                        continue
                    position = str(obj.get("Position") or "Property Advisor").strip()
                    profile_url = str(obj.get("Link") or "").strip()
                    if not profile_url and obj.get("URLSegment"):
                        profile_url = f"https://www.brighton.co.id/{obj['URLSegment']}"
                    office = obj.get("Office") if isinstance(obj.get("Office"), dict) else {}
                    office_name = str(office.get("Name") or "Brighton").strip()
                    loc = str(office.get("LocationAndProvince") or "").strip()
                    total_l = obj.get("TotalListing")
                    sell_l = obj.get("TotalSell") or 0
                    rent_l = obj.get("TotalRent") or 0
                    listing_count = int(total_l) if isinstance(total_l, (int, float)) else None

                    phone_str = " / ".join(valid_phones)
                    text = (
                        f"Saya agen properti {office_name} ({position}). "
                        f"Wilayah: {loc}. Dijual / disewakan properti. "
                        f"Total Listing: {listing_count if listing_count is not None else 0} ({sell_l} jual, {rent_l} sewa). "
                        f"WA {phone_str}"
                    )
                    links = [{"text": "WhatsApp", "url": f"https://wa.me/{p}"} for p in valid_phones]
                    messages.append(
                        {
                            "author": name,
                            "author_platform_id": f"brighton:{aid}",
                            "profile_url": profile_url or page_url,
                            "post_url": profile_url or f"{page_url}#brighton-{aid}",
                            "published_at_raw": "",
                            "text": text,
                            "links": links,
                            "declared_listing_count": listing_count,
                        }
                    )
                    continue
            except Exception:
                pass
        pos = idx + 12
    return messages


def _parse_asiaone_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    seen: set[str] = set()
    for a in soup.select('a[href^="/property-consultant/"]'):
        href = (a.get("href") or "").strip()
        if not href or "/top" in href or href in seen:
            continue
        seen.add(href)
        card = a.find_parent("div")
        while card and len(card.get_text(" ", strip=True)) < 45 and card.parent:
            card = card.parent
        if not card:
            continue
        raw_text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
        lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
        name = lines[0] if lines else ""
        if not name or name.lower() == "profil selengkapnya":
            continue
        m_sell = re.search(r"(\d+)\s*Properti\s*Jual", raw_text, re.I)
        m_rent = re.search(r"(\d+)\s*Properti\s*Sewa", raw_text, re.I)
        listing_count = None
        if m_sell or m_rent:
            listing_count = (int(m_sell.group(1)) if m_sell else 0) + (int(m_rent.group(1)) if m_rent else 0)
        profile_url = urljoin(page_url, href)
        slug = href.rstrip("/").split("/")[-1]
        text = (
            f"Saya agen properti Asia One Property. Dijual / disewakan properti.\n"
            f"{raw_text}"
        )
        messages.append(
            {
                "author": name,
                "author_platform_id": f"asiaone:{slug}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text[:4000],
                "links": [],
                "declared_listing_count": listing_count,
            }
        )
    return messages


def _parse_discovery_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    seen: set[str] = set()
    for a in soup.select("a.pop-up-form-call[data-phone]"):
        phone_raw = (a.get("data-phone") or "").strip()
        if not _is_usable_agent_phone(phone_raw):
            continue
        name = (a.get("data-name") or "").strip()
        branch = (a.get("data-branch") or "").strip()
        permalink = (a.get("data-permalink") or "").strip()
        mid = (a.get("data-marketing") or _slugify(name)).strip()
        if not name or mid in seen:
            continue
        seen.add(mid)
        clean_phone = _clean_digits(phone_raw)
        profile_url = urljoin(page_url, permalink) if permalink else page_url
        text = (
            f"Saya agen properti Discovery Property {branch}. "
            f"Dijual dan disewakan properti. WA {clean_phone}"
        )
        messages.append(
            {
                "author": name,
                "author_platform_id": f"discovery:{mid}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text,
                "links": [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}],
                "declared_listing_count": None,
            }
        )
    return messages


def _parse_winston_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for idx, card in enumerate(soup.select(".agent_card"), start=1):
        name_el = card.select_one(".nama_agent")
        phone_el = card.select_one(".nomor_agent")
        office_el = card.select_one(".kantor_agent")
        link_el = card.select_one("a[href]")
        name = name_el.get_text(" ", strip=True) if name_el else ""
        phone_raw = phone_el.get_text(" ", strip=True) if phone_el else ""
        office = office_el.get_text(" ", strip=True) if office_el else "Winston"
        if not name or not _is_usable_agent_phone(phone_raw):
            continue
        clean_phone = _clean_digits(phone_raw)
        profile_url = urljoin(page_url, link_el.get("href", "")) if link_el and link_el.get("href") else page_url
        slug = _slugify(profile_url.rstrip("/").split("/")[-1] or name) or f"w{idx}"
        text = (
            f"Saya agen properti {office}. Dijual dan disewakan properti. WA {clean_phone}"
        )
        messages.append(
            {
                "author": name,
                "author_platform_id": f"winston:{slug}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text,
                "links": [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}],
                "declared_listing_count": None,
            }
        )
    return messages


def _parse_9properti_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for idx, card in enumerate(soup.select(".agents-grid"), start=1):
        name_el = card.select_one(".fr-can-name a, h4 a, h3 a, h5 a")
        name = name_el.get_text(" ", strip=True) if name_el else ""
        if not name:
            continue
        raw_text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
        links = _filter_links_against_hotlines(
            [{"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))} for a in card.select("a[href]") if a.get("href")]
        )
        profile_url = urljoin(page_url, name_el.get("href", "")) if name_el and name_el.get("href") else page_url
        m_prop = re.search(r"(\d+)\s*(?:properties|properti|listing)", raw_text, re.I)
        listing_count = int(m_prop.group(1)) if m_prop else None
        slug = _slugify(profile_url.rstrip("/").split("/")[-1] or name) or f"9p{idx}"
        text = f"Saya agen properti 9Pro. Dijual dan disewakan properti.\n{raw_text}"
        messages.append(
            {
                "author": name,
                "author_platform_id": f"9properti:{slug}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text[:4000],
                "links": links[:12],
                "declared_listing_count": listing_count,
            }
        )
    return messages


def _parse_9pro_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for idx, card in enumerate(soup.select(".media"), start=1):
        link_el = card.select_one('a[href*="/agent/"]')
        name_el = card.select_one("h2, h3, h4, h5, .agent-name") or link_el
        name = name_el.get_text(" ", strip=True) if name_el else ""
        if not name:
            continue
        raw_text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
        links = _filter_links_against_hotlines(
            [{"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))} for a in card.select("a[href]") if a.get("href")]
        )
        profile_url = urljoin(page_url, link_el.get("href", "")) if link_el and link_el.get("href") else page_url
        slug = _slugify(profile_url.rstrip("/").split("/")[-1] or name) or f"9pro{idx}"
        text = f"Saya agen properti 9Pro. Dijual dan disewakan properti.\n{raw_text}"
        messages.append(
            {
                "author": name,
                "author_platform_id": f"9pro:{slug}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text[:4000],
                "links": links[:12],
                "declared_listing_count": None,
            }
        )
    return messages


def _parse_galaxy_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    h1 = soup.select_one("h1")
    name = h1.get_text(" ", strip=True) if h1 else ""
    if not name:
        return []
    # Strip global header/footer before extracting contact links
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]')
            if a.get("href")
        ]
    )
    m_lst = re.search(r"(\d+)\s*Listing", raw_text, re.I)
    listing_count = int(m_lst.group(1)) if m_lst else None
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti Galaxy Property. Dijual dan disewakan properti.\n{raw_text[:3000]}"
    return [
        {
            "author": name,
            "author_platform_id": f"galaxy:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_harcourts_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    h1 = soup.select_one("h1, h2")
    name = h1.get_text(" ", strip=True) if h1 else ""
    if not name:
        return []
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]')
            if a.get("href")
        ]
    )
    m_lst = re.search(r"Total\s*(\d+)", raw_text, re.I)
    listing_count = int(m_lst.group(1)) if m_lst else None
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti Harcourts Indonesia. Dijual dan disewakan properti.\n{raw_text[:3000]}"
    return [
        {
            "author": name,
            "author_platform_id": f"harcourts:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_gadingpro_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    h1 = soup.select_one("h1, h2")
    name = h1.get_text(" ", strip=True) if h1 else ""
    if not name:
        return []
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]')
            if a.get("href")
        ]
    )
    m_lst = re.search(r"(\d+)\s*listing", raw_text, re.I)
    listing_count = int(m_lst.group(1)) if m_lst else None
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti GadingPro Surabaya. Wilayah: Surabaya. Dijual dan disewakan properti.\n{raw_text[:2500]}"
    return [
        {
            "author": name,
            "author_platform_id": f"gadingpro_sby:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": listing_count,
        }
    ]


def parse_agency_directory_html(html: str, page_url: str) -> dict[str, Any]:
    """Deterministically parse public agency/agent directory HTML (site-specific + generic fallback)."""
    host = urlparse(page_url).netloc.lower()
    path = urlparse(page_url).path.lower()
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""

    messages: list[dict[str, Any]] = []
    if "brighton.co.id" in host:
        messages = _parse_brighton_html(html, page_url)
    elif "asiaone.co.id" in host:
        messages = _parse_asiaone_html(soup, page_url)
    elif "discoveryproperty.id" in host:
        messages = _parse_discovery_html(soup, page_url)
    elif "winstonindonesia.com" in host:
        messages = _parse_winston_html(soup, page_url)
    elif "9properti.co.id" in host:
        messages = _parse_9properti_html(soup, page_url)
    elif "9pro.co.id" in host:
        messages = _parse_9pro_html(soup, page_url)
    elif "galaxyproperty.co.id" in host and "/property-consultant/" in path:
        messages = _parse_galaxy_profile_html(soup, page_url)
    elif "harcourts.co.id" in host and "/agent/" in path:
        messages = _parse_harcourts_profile_html(soup, page_url)
    elif "gadingprosurabaya.com" in host and "/agents/" in path:
        messages = _parse_gadingpro_profile_html(soup, page_url)
    else:
        cards = soup.select(".agent-card, .listing-card, article, [data-agent-card]")
        if cards:
            for idx, card in enumerate(cards, start=1):
                text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
                if len(text) < 15:
                    continue
                name_el = card.select_one("[data-field='agent'], .agent-name, h2, h3")
                author = name_el.get_text(" ", strip=True) if name_el else ""
                links = _filter_links_against_hotlines(
                    [
                        {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
                        for a in card.select("a[href]")
                        if a.get("href")
                    ]
                )
                card_id = card.get("data-agent-id") or card.get("id") or f"card-{idx}"
                messages.append(
                    {
                        "author": author,
                        "author_platform_id": f"web_agent:{card_id}",
                        "profile_url": links[0]["url"] if links else page_url,
                        "post_url": f"{page_url}#{card_id}",
                        "published_at_raw": "",
                        "text": text[:8000],
                        "links": links[:15],
                        "declared_listing_count": None,
                    }
                )
        else:
            full_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
            links = _filter_links_against_hotlines(
                [
                    {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
                    for a in soup.select("a[href]")
                    if a.get("href")
                ]
            )
            if len(full_text) >= 15:
                messages.append(
                    {
                        "author": title,
                        "author_platform_id": "",
                        "profile_url": page_url,
                        "post_url": page_url,
                        "published_at_raw": "",
                        "text": full_text[:12000],
                        "links": links[:25],
                        "declared_listing_count": None,
                    }
                )

    return {
        "url": page_url,
        "title": title,
        "visible_article_count": len(messages),
        "messages": messages,
        "discovered_groups": [],
    }
