from __future__ import annotations

from typing import Any
from urllib.parse import urljoin

import httpx
from bs4 import BeautifulSoup

ADAPTER_VERSION = "agency_web_v1"


async def fetch_agency_directory_posts(url: str, timeout_sec: float = 20.0) -> dict[str, Any]:
    """Read a public brokerage/agency directory HTML page into standard observation dicts."""
    headers = {
        "User-Agent": "R123-PublicDirectory-Collector/1.0 (+internal-research)",
        "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8",
    }
    async with httpx.AsyncClient(timeout=timeout_sec, follow_redirects=True, headers=headers) as client:
        resp = await client.get(url)
        resp.raise_for_status()
        html = resp.text
        final_url = str(resp.url)

    return parse_agency_directory_html(html, final_url)


def parse_agency_directory_html(html: str, page_url: str) -> dict[str, Any]:
    """Deterministically parse public agency/agent directory HTML (testable offline on fixtures)."""
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select(".agent-card, .listing-card, article, [data-agent-card]")
    messages: list[dict[str, Any]] = []

    if cards:
        for idx, card in enumerate(cards, start=1):
            text = card.get_text("\n", strip=True)
            if len(text) < 15:
                continue
            name_el = card.select_one("[data-field='agent'], .agent-name, h2, h3")
            author = name_el.get_text(" ", strip=True) if name_el else ""
            links = [
                {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
                for a in card.select("a[href]")
                if a.get("href")
            ]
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
                }
            )
    else:
        full_text = soup.get_text("\n", strip=True)
        links = [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select("a[href]")
            if a.get("href")
        ]
        if len(full_text) >= 15:
            messages.append(
                {
                    "author": soup.title.get_text(" ", strip=True) if soup.title else "",
                    "author_platform_id": "",
                    "profile_url": page_url,
                    "post_url": page_url,
                    "published_at_raw": "",
                    "text": full_text[:12000],
                    "links": links[:25],
                }
            )

    return {
        "url": page_url,
        "title": soup.title.get_text(" ", strip=True) if soup.title else "",
        "visible_article_count": len(cards),
        "messages": messages,
        "discovered_groups": [],
    }
