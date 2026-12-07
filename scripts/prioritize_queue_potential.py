#!/usr/bin/env python3
"""Queue Potential Prioritizer for facebook and agency_web scraping queues.

Re-scores `crawl_job.priority` ONLY for rows where `status = 'queued'` so the head
of both scraping queues ALWAYS leads with the highest-potential property agents
and highest-yield broker communities.

Safety guarantees:
- ONLY executes `UPDATE crawl_job SET priority = ? WHERE job_id = ? AND status = 'queued'`.
- NEVER modifies `leased`, `succeeded`, `failed_terminal`, `paused_*`, `retry_wait`,
  `runtime_control`, `entity`, `contact_point`, `super_confident_audit`, or any other table.
- Uses WAL-safe SQLite connections (`timeout=30.0`, `PRAGMA busy_timeout=15000;`).
- Polite read-only `httpx` GETs with bounded concurrency (`<= 6`) for Groperti directory pages.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sqlite3
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
from bs4 import BeautifulSoup

DEFAULT_DB_PATH = Path(r"C:\Users\diedr\fb-scrapper\data\collector.db")
DEFAULT_GROPERTI_CACHE = Path(r"C:\Users\diedr\fb-scrapper\data\groperti_directory_cache.json")

HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
    "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8",
}

# =============================================================================
# Agency Web Scoring Rules (priority 40..99)
# =============================================================================

# Platform HQ / corporate aggregator accounts on Groperti (hotlines scrubbed by adapter)
GROPERTI_CORPORATE_SLUGS = {
    "groperti",
    "groperti-indonesia",
    "groperti-official",
}

INDEPENDENT_AGENCY_LABELS = {
    "",
    "independent",
    "independen",
    "agen independen",
    "agent independen",
    "perorangan",
    "pribadi",
    "freelance",
    "freelancer",
    "individu",
    "individual",
    "personal",
    "self employed",
}

AGENCY_TIER1_LOC_RE = re.compile(
    r"\b("
    r"jakarta|jaksel|jakbar|jakut|jakpus|jaktim|dki|"
    r"tangerang|tangsel|bsd|serpong|bintaro|alam\s+sut[e]?ra|pik|kelapa\s+gading|"
    r"surabaya|bandung|bali|badung|denpasar|canggu|seminyak|ubud|kuta|gianyar|"
    r"medan|semarang|batam|bekasi|depok|bogor|sentul|yogyakarta|jogja|sleman"
    r")\b",
    re.I,
)

# Known high-yield official brokerage networks (for future Wave-3 re-runs)
OFFICIAL_BROKERAGE_HOSTS = {
    "brighton.co.id",
    "www.brighton.co.id",
    "newapi.propnex.id",
    "propnexplus.com",
    "api.myproindonesia.com",
    "apinew.mutualproperty.co.id",
    "harcourts.co.id",
    "www.harcourts.co.id",
    "asiaone.co.id",
    "discoveryproperty.id",
    "winstonindonesia.com",
    "www.winstonindonesia.com",
    "gadingprosurabaya.com",
    "www.gadingprosurabaya.com",
    "9properti.co.id",
    "9pro.co.id",
    "properthy.com",
    "masuksini.com",
    "petarumah.com",
    "eastons.co.id",
    "mansionpro.id",
    "www.mansionpro.id",
    "jogjarealty.com",
    "prestigeproperty.id",
    "incomerealty.id",
    "ljhimb.com",
    "quantumproperty.co.id",
    "propertyhub.id",
    "pointpropertysolo.id",
    "unityproperty.co.id",
    "aaindonesia.co.id",
    "www.aaindonesia.co.id",
    "phinisiproperty.com",
    "www.phinisiproperty.com",
    "kamirealty.co.id",
    "www.kamirealty.co.id",
    "interpro.id",
    "www.interpro.id",
    "raywhite.co.id",
    "www.raywhite.co.id",
    "era.co.id",
    "www.era.co.id",
    "century21.co.id",
    "www.century21.co.id",
    "xaviermarks.com",
    "www.xaviermarks.com",
    "ljhooker.co.id",
    "www.ljhooker.co.id",
}


# =============================================================================
# Facebook Potential Scoring Rules (priority 15..98)
# =============================================================================

FB_PROPERTY_REQUIRED_PATTERNS = [
    r"\bpropert[iy]\b", r"\brumah\b", r"\btanah\b", r"\bkavling\b", r"\bkaveling\b",
    r"\bruko\b", r"\bapartemen\b", r"\bapartment\b", r"\bvilla\b", r"\bvila\b",
    r"\bgudang\b", r"\bpabrik\b", r"\bperumahan\b", r"\bperum\b", r"\bcluster\b",
    r"\breal\s*estate\b", r"\brealty\b", r"\bbroker\b", r"\bkpr\b", r"\bhunian\b",
    r"\bresidence\b", r"\blahan\b", r"\bkios\b", r"\bgedung\b", r"\bhotel\b",
    r"\bresort\b", r"\bkost\b", r"\bkosan\b", r"\bkontrakan\b", r"\bshophouse\b",
    r"\btownhouse\b", r"\bcondo\b", r"\bdeveloper\b", r"\bco[\s\-]?broke\b", r"\bcobroke\b",
    r"\bpips\b", r"\blisting\b",
]

# Mixed FJB / non-property categories that must NEVER rise to the head of the queue
FB_NON_PROPERTY_HARD_REJECT = [
    r"\bbarang\s+bekas\b",
    r"\bbarang\s+baru\s+dan\s+(?:bekas|seken|second)\b",
    r"\baneka\s+barang\b",
    r"\bjual\s+beli\s+hp\b",
    r"\bhandphone\b",
    r"\bgadget\b",
    r"\bmobil\b",
    r"\bmotor\b",
    r"\bhewan\b",
    r"\bkucing\b",
    r"\bburung\b",
    r"\bloker\b",
    r"\blowongan\b",
    r"\bkuliner\b",
    r"\bmakanan\b",
    r"\bpakaian\b",
    r"\bbaju\b",
    r"\belektronik\b",
    r"\bfurniture\b",
    r"\bslot\b",
    r"\bpulsa\b",
    r"\bskincare\b",
    r"\bkosmetik\b",
    r"\bsepeda\b",
    r"\bjual\s+beli\s+online\b",
]

FB_SUSPICIOUS_SLUG_RE = re.compile(r"(slot\d*|pasar\.hewan|gadget)", re.I)
FB_CAUTION_SLUG_RE = re.compile(r"(crypto|otomoti|judol|slot)", re.I)

# Core Broker / Agent / Co-Broke / Network communities (+30)
FB_CORE_BROKER_PATTERNS = [
    r"\bagen\b",
    r"\bagent\b",
    r"\bbroker\b",
    r"\bco[\s\-]?broke\b",
    r"\bcobroke\b",
    r"\bjaringan\s+propert[iy]\b",
    r"\bforum\s+propert[iy]\b",
    r"\bkomunitas\s+propert[iy]\b",
    r"\bkomunitas\s+developer\b",
    r"\bkomunitas\s+(?:jual\s+beli\s+)?(?:rumah|propert[iy])\b",
    r"\bmarketing\s+propert[iy]\b",
    r"\bkonsultan\s+propert[iy]\b",
    r"\bproperty\s+consultant\b",
    r"\blisting\b",
    r"\blistings\b",
    r"\bmediator\b",
    r"\bdeveloper\b",
    r"\bbursa\s+propert[iy]\b",
    r"\breal\s*estate\b",
    r"\brealty\b",
    r"\barebi\b",
]

FB_BROKER_SLUG_RE = re.compile(
    r"(agen|agent|broker|cobroke|co-broke|jaringan|realty|realtor|developer|konsultan|listing)",
    re.I,
)

# Broad "Properti Indonesia" / Investor communities (+26)
FB_BROAD_BROKER_PATTERNS = [
    r"\bpropert[iy]\s*[\-\|]?\s*indonesia\b",
    r"\bbursa\s+jual\s+beli\s+(?:rumah|tanah|propert[iy])\b",
    r"\binvestor\b",
]

# Commercial / Luxury / High-Value Asset communities (+26, or +2 extra on Core Broker)
FB_HIGH_VALUE_ASSET_PATTERNS = [
    r"\bruko\b",
    r"\bkomersial\b",
    r"\bcommercial\b",
    r"\bmewah\b",
    r"\bluxury\b",
    r"\bcluster\b",
    r"\bapartemen\b",
    r"\bapartment\b",
    r"\bvilla\b",
    r"\bvila\b",
    r"\bgudang\b",
    r"\bpabrik\b",
    r"\bwarehouse\b",
    r"\bhotel\b",
    r"\bresort\b",
    r"\blahan\s+industri\b",
]

# Tier-1 High-Value Metro Bonus (+22)
FB_TIER1_METRO_PATTERNS = [
    r"\bjakarta\b", r"\bjaksel\b", r"\bjakbar\b", r"\bjakut\b", r"\bjakpus\b", r"\bjaktim\b",
    r"\bjabodetabek\b", r"\bdki\b", r"\bpik\b", r"\bpantai\s+indah\s+kapuk\b",
    r"\bkelapa\s+gading\b", r"\bbsd\b", r"\bgading\s+serpong\b", r"\bserpong\b",
    r"\balam\s+sut[e]?ra\b", r"\bbintaro\b", r"\btangerang\s+selatan\b", r"\btangsel\b",
    r"\btangerang\b", r"\bsurabaya\b", r"\bsby\b", r"\bbandung\b",
    r"\bbali\b", r"\bcanggu\b", r"\bseminyak\b", r"\bubud\b", r"\bdenpasar\b",
    r"\bbadung\b", r"\bkuta\b", r"\bsanur\b", r"\bgianyar\b",
    r"\bmedan\b", r"\bsemarang\b", r"\bbatam\b", r"\bbekasi\b", r"\bdepok\b",
    r"\bbogor\b", r"\bsentul\b", r"\bcibubur\b",
    r"\byogyakarta\b", r"\bjogja\b", r"\bjogjakarta\b", r"\bsleman\b", r"\bdiy\b",
]

# Tier-2 Active Regional Metro Bonus (+12)
FB_TIER2_METRO_PATTERNS = [
    r"\bsidoarjo\b", r"\bgresik\b", r"\bmalang\b", r"\bbatu\b",
    r"\bsolo\b", r"\bsurakarta\b", r"\bsoloraya\b", r"\bsukoharjo\b", r"\bkaranganyar\b", r"\bklaten\b",
    r"\bmakassar\b", r"\bpalembang\b", r"\bpekanbaru\b", r"\bbalikpapan\b",
    r"\bsamarinda\b", r"\bpontianak\b", r"\bkalbar\b", r"\bmanado\b",
    r"\blampung\b", r"\bbandar\s+lampung\b", r"\blombok\b", r"\bmataram\b",
    r"\bcirebon\b", r"\bkarawang\b", r"\bcikarang\b",
    r"\bbanjarmasin\b", r"\bpurwokerto\b", r"\bpadang\b", r"\bserang\b", r"\bcilegon\b",
]

FB_NATIONAL_PATTERNS = [
    r"\bindonesia\b", r"\bnasional\b", r"\bse[\-\s]?indonesia\b", r"\bnusantara\b",
]

# Noise / Low-Yield Penalty (-18)
FB_NOISE_PATTERNS = [
    r"\bmurah\b", r"\bsubsidi\b", r"\bkontrakan\b", r"\bkosan\b", r"\bkost\s+harian\b",
    r"\bover\s*kredit\b", r"\btake\s*over\b", r"\btanah\s+sawah\b", r"\bsawah\b",
    r"\bpekarangan\b", r"\bkampung\b", r"\btanpa\s+perantara\b", r"\bbebas\s+perantara\b",
    r"\bowner\s+langsung\b", r"\blangsung\s+pemilik\b", r"\bjual\s+beli\s+umum\b",
    r"\bpasar\b", r"\bfjb\b", r"\bgadai\b", r"\bgade\b",
]

FB_ANTI_BROKER_PATTERNS = [
    r"\btanpa\s+perantara\b", r"\bbebas\s+perantara\b", r"\bno\s+broker\b",
    r"\banti\s+calo\b", r"\bowner\s+langsung\b", r"\bpemilik\s+langsung\b",
]


def _any_match(patterns: list[str], text: str) -> bool:
    return any(re.search(p, text, re.I) for p in patterns)


def _parse_int(val: str) -> int:
    digits = re.sub(r"\D", "", val or "")
    return int(digits) if digits else 0


# =============================================================================
# Polite Groperti Directory Fetcher (concurrency <= 6)
# =============================================================================

def _resolve_nextjs_streaming_templates(soup: BeautifulSoup) -> None:
    """Hydrate Next.js streaming `<template id='P:x'>` slots from `<div hidden id='S:x'>`."""
    s_map: dict[str, Any] = {}
    for div in soup.select('div[hidden][id^="S:"]'):
        sid = div.get("id") or ""
        if sid.startswith("S:"):
            s_map[sid[2:]] = div
    for tpl in soup.select('template[id^="P:"]'):
        pid = tpl.get("id") or ""
        src = s_map.get(pid[2:])
        if src is not None:
            tpl.replace_with(BeautifulSoup(src.decode_contents(), "html.parser"))


def parse_groperti_directory_page(html: str, page_num: int) -> tuple[list[dict[str, Any]], int | None]:
    """Parse one paginated Groperti `/agen?page=N` page into agent metadata dicts."""
    soup = BeautifulSoup(html, "html.parser")
    _resolve_nextjs_streaming_templates(soup)

    total_pages = None
    m_pg = re.search(r"halaman\s+\d+\s+dari\s+([\d.,]+)", soup.get_text(" ", strip=True), re.I)
    if m_pg:
        total_pages = _parse_int(m_pg.group(1))

    org_type_map: dict[str, str] = {}
    for sc in soup.select('script[type="application/ld+json"]'):
        try:
            obj = json.loads(sc.string or "")
            if isinstance(obj, dict) and isinstance(obj.get("itemListElement"), list):
                for it in obj["itemListElement"]:
                    item = it.get("item") if isinstance(it, dict) else None
                    if isinstance(item, dict) and item.get("url"):
                        slug = str(item["url"]).rstrip("/").split("/")[-1].lower()
                        org_type_map[slug] = str(item.get("@type") or "")
        except Exception:
            pass

    agents: list[dict[str, Any]] = []
    seen_on_page: set[str] = set()
    for pos, art in enumerate(soup.select("article"), start=1):
        a = art.select_one('h2 a[href^="/agen/"]') or art.select_one('a[href^="/agen/"]')
        if not a:
            continue
        href = (a.get("href") or "").split("#")[0].rstrip("/")
        if not href.startswith("/agen/"):
            continue
        slug = href[len("/agen/"):].strip().lower()
        if not slug or "/" in slug or slug in seen_on_page:
            continue
        seen_on_page.add(slug)

        name = a.get_text(" ", strip=True)
        verified = bool(art.select_one('[aria-label="Agen terverifikasi"], [title="Terverifikasi"]'))

        agency_name = ""
        role = ""
        h2 = art.select_one("h2")
        if h2 and h2.parent:
            sub = h2.find_next_sibling("div")
            if sub:
                spans = [
                    sp.get_text(" ", strip=True)
                    for sp in sub.select("span")
                    if sp.get_text(" ", strip=True) not in {"", "•"}
                ]
                if len(spans) >= 1:
                    agency_name = spans[0]
                if len(spans) >= 2:
                    role = spans[1]

        loc_el = art.select_one("svg.lucide-map-pin")
        location = loc_el.parent.get_text(" ", strip=True) if (loc_el and loc_el.parent) else ""

        dijual = 0
        disewa = 0
        stats_div = art.select_one('[aria-label="Statistik listing agen"]')
        stats_txt = stats_div.get_text(" | ", strip=True) if stats_div else art.get_text(" | ", strip=True)
        m_j = re.search(r"Dijual\s*\|\s*([\d.,]+)", stats_txt, re.I)
        m_s = re.search(r"Disewa\s*\|\s*([\d.,]+)", stats_txt, re.I)
        if m_j:
            dijual = _parse_int(m_j.group(1))
        if m_s:
            disewa = _parse_int(m_s.group(1))

        ag_l = agency_name.strip().lower()
        name_l = name.strip().lower()
        is_agency_affiliated = bool(ag_l and ag_l not in INDEPENDENT_AGENCY_LABELS and ag_l != name_l)

        agents.append(
            {
                "slug": slug,
                "url": f"https://groperti.com/agen/{slug}",
                "name": name,
                "agency_name": agency_name,
                "role": role,
                "location": location,
                "verified": verified,
                "schema_type": org_type_map.get(slug, ""),
                "is_agency_affiliated": is_agency_affiliated,
                "dijual": dijual,
                "disewa": disewa,
                "total_listings": dijual + disewa,
                "page": page_num,
                "pos_on_page": pos,
            }
        )

    return agents, total_pages


async def fetch_groperti_directory_index(concurrency: int = 6) -> dict[str, dict[str, Any]]:
    """Politely fetch all Groperti paginated directory pages with bounded concurrency (<= 6)."""
    eff_conc = max(1, min(6, concurrency))
    sem = asyncio.Semaphore(eff_conc)
    results: dict[str, dict[str, Any]] = {}
    failed_pages: list[int] = []

    async with httpx.AsyncClient(timeout=25.0, follow_redirects=True, headers=HTTP_HEADERS) as client:
        r1 = await client.get("https://groperti.com/agen?page=1")
        r1.raise_for_status()
        agents1, total_pages = parse_groperti_directory_page(r1.text, 1)
        for ag in agents1:
            results[ag["slug"]] = ag
        total_pages = total_pages or 132

        async def fetch_page(p: int) -> None:
            async with sem:
                for attempt in range(3):
                    try:
                        resp = await client.get(f"https://groperti.com/agen?page={p}")
                        if resp.status_code == 200:
                            ags, _ = parse_groperti_directory_page(resp.text, p)
                            for ag in ags:
                                prev = results.get(ag["slug"])
                                if not prev or ag["total_listings"] > prev["total_listings"]:
                                    results[ag["slug"]] = ag
                            return
                        await asyncio.sleep(0.6 * (attempt + 1))
                    except Exception:
                        await asyncio.sleep(0.8 * (attempt + 1))
                failed_pages.append(p)

        await asyncio.gather(*(fetch_page(p) for p in range(2, total_pages + 1)))

    if failed_pages:
        print(f"[warn] Groperti failed pages ({len(failed_pages)}): {failed_pages[:15]}", file=sys.stderr)
    return results


def load_or_fetch_groperti_index(
    cache_path: Path,
    *,
    refresh: bool = False,
    max_age_hours: float = 24.0,
    concurrency: int = 6,
) -> dict[str, dict[str, Any]]:
    if not refresh and cache_path.exists():
        age_hours = (time.time() - cache_path.stat().st_mtime) / 3600.0
        if age_hours <= max_age_hours:
            try:
                raw = json.loads(cache_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict) and len(raw) > 100:
                    # Normalize is_agency_affiliated in case cache was generated with earlier heuristic
                    for slug, item in raw.items():
                        ag_l = str(item.get("agency_name") or "").strip().lower()
                        nm_l = str(item.get("name") or "").strip().lower()
                        item["is_agency_affiliated"] = bool(
                            ag_l and ag_l not in INDEPENDENT_AGENCY_LABELS and ag_l != nm_l
                        )
                    print(f"[groperti] Loaded {len(raw)} indexed agents from cache ({age_hours:.1f}h old): {cache_path}")
                    return raw
            except Exception as exc:
                print(f"[warn] Could not read Groperti cache ({exc}); fetching live...", file=sys.stderr)

    print(f"[groperti] Fetching live directory pages politely (concurrency={min(6, max(1, concurrency))})...")
    t0 = time.time()
    index = asyncio.run(fetch_groperti_directory_index(concurrency=concurrency))
    print(f"[groperti] Indexed {len(index)} unique agents in {time.time() - t0:.1f}s")
    if index:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(json.dumps(index, ensure_ascii=False, indent=2), encoding="utf-8")
    return index


# =============================================================================
# Scoring Functions
# =============================================================================

def score_agency_web_job(
    url: str,
    title: str,
    groperti_index: dict[str, dict[str, Any]],
) -> tuple[int, str, dict[str, Any]]:
    """Return (priority_40_to_99, reason_summary, detail_meta) for a queued agency_web job."""
    host = urlparse(url or "").netloc.lower()
    path = urlparse(url or "").path.lower()

    # 1. Galaxy Property -> Priority 95 (proven official brokerage network, quick win!)
    if "galaxyproperty.co.id" in host:
        return 95, "galaxy_official_brokerage_quick_win", {"host": host}

    # 2. DBREI -> Priority 88 (proven Surabaya/Jakarta/Malang brokerage!)
    if "dbrei.id" in host:
        return 88, "dbrei_official_brokerage", {"host": host}

    # 3. Groperti -> listing-count driven tiers (96-99, 91-94, 73-83, 55-59, 40-53)
    if "groperti.com" in host and "/agen/" in path:
        slug = path.rstrip("/").split("/")[-1].lower()
        info = groperti_index.get(slug)

        # Corporate platform HQ account -> demote below active individual agents
        if slug in GROPERTI_CORPORATE_SLUGS:
            return 45, "groperti_platform_hq_account", {
                "host": host,
                "slug": slug,
                "total_listings": (info or {}).get("total_listings", 0),
                "name": (info or {}).get("name", title),
                "agency_name": (info or {}).get("agency_name", "GroPerti Indonesia"),
            }

        if info:
            tl = int(info.get("total_listings") or 0)
            dijual = int(info.get("dijual") or 0)
            disewa = int(info.get("disewa") or 0)
            is_ag = bool(info.get("is_agency_affiliated"))
            verified = bool(info.get("verified"))
            loc = str(info.get("location") or "")
            is_tier1_loc = bool(AGENCY_TIER1_LOC_RE.search(loc))
            page_num = int(info.get("page") or 999)

            meta = {
                "host": host,
                "slug": slug,
                "name": info.get("name", ""),
                "agency_name": info.get("agency_name", ""),
                "location": loc,
                "total_listings": tl,
                "dijual": dijual,
                "disewa": disewa,
                "verified": verified,
                "is_agency_affiliated": is_ag,
                "page": page_num,
            }

            # Power Agents (50+ listings) -> 96..99 (STRICTLY above Galaxy 95)
            if tl >= 200:
                return 99, f"groperti_power_agent({tl} listings: J={dijual},S={disewa})", meta
            if tl >= 100:
                return 98, f"groperti_power_agent({tl} listings: J={dijual},S={disewa})", meta
            if tl >= 70:
                return 97, f"groperti_power_agent({tl} listings: J={dijual},S={disewa})", meta
            if tl >= 50:
                return 96, f"groperti_power_agent({tl} listings: J={dijual},S={disewa})", meta

            # Active Multi-Listing (10..49 listings) -> 91..94 (between Galaxy 95 & DBREI 88)
            if tl >= 35:
                return 94, f"groperti_multi_listing({tl} listings)", meta
            if tl >= 25:
                return 93, f"groperti_multi_listing({tl} listings)", meta
            if tl >= 15:
                return 92, f"groperti_multi_listing({tl} listings)", meta
            if tl >= 10:
                p = 91 + (1 if (is_ag and verified) else 0)
                return p, f"groperti_multi_listing({tl} listings)", meta

            # Active Small-Portfolio (2..9 listings) -> 73..83 (centered ~75, below DBREI 88)
            if tl >= 7:
                p = 81 + (1 if is_ag else 0) + (1 if is_tier1_loc else 0)
                return min(84, p), f"groperti_active_2_9({tl} listings)", meta
            if tl >= 4:
                p = 77 + (1 if is_ag else 0) + (1 if is_tier1_loc else 0)
                return min(80, p), f"groperti_active_2_9({tl} listings)", meta
            if tl >= 2:
                p = 73 + (1 if is_ag else 0) + (1 if is_tier1_loc else 0)
                return min(76, p), f"groperti_active_2_9({tl} listings)", meta

            # 1 listing -> 55..59
            if tl == 1:
                p = 55 + (2 if is_ag else 0) + (1 if verified else 0) + (1 if is_tier1_loc else 0)
                return min(59, p), f"groperti_single_listing(1 listing, ag={int(is_ag)})", meta

            # 0 listings -> 44..53 (brokerage-affiliated & Tier-1 first)
            p = 44 + (4 if is_ag else 0) + (2 if verified else 0) + (2 if is_tier1_loc else 0) + (1 if page_num <= 40 else 0)
            return max(40, min(53, p)), f"groperti_zero_listing(0 listings, ag={int(is_ag)}, p={page_num})", meta

        # Fallback if Groperti agent not found on directory pages
        slug_is_office = bool(re.search(r"(property|properti|realty|ray-white|century|brighton|era-|propnex|ljh|harcourts|xavier)", slug))
        return (46 if slug_is_office else 42), "groperti_unmatched_fallback", {"host": host, "slug": slug}

    # 4. Other / future Wave-3 brokerage networks
    if host in OFFICIAL_BROKERAGE_HOSTS:
        return 86, f"official_brokerage_network({host})", {"host": host}
    return 82, f"agency_web_directory({host})", {"host": host}


def extract_fb_group_base_url(url: str) -> str:
    if not url:
        return ""
    idx = url.find("/search")
    return url[:idx].rstrip("/") if idx > 0 else url.rstrip("/")


def extract_fb_group_slug(url: str) -> str:
    base = extract_fb_group_base_url(url)
    m = re.search(r"/groups/([^/?#]+)", base)
    return (m.group(1) if m else "").lower()


def clean_fb_group_title(title: str) -> str:
    t = re.sub(r"\s*\[cari:.*?\]\s*$", "", title or "").strip()
    t = re.sub(r"^PUBLIC\s+GROUP\s*•\s*[\d,.]+[KM]?\s+MEMBERS\s*", "", t, flags=re.I).strip()
    return re.sub(r"\s+", " ", t)


def score_facebook_job(
    job_type: str,
    url: str,
    title: str,
    region: str,
    discovery_reason: str,
    prior_succeeded_count: int = 0,
) -> tuple[int, list[str]]:
    """Return (priority_15_to_98, reason_tags) for a queued facebook job."""
    if job_type == "fb_posts_search":
        return 42, ["posts_search(42)"]
    if job_type == "fb_groups_search":
        return 40, ["groups_discovery_search(40)"]

    clean_title = clean_fb_group_title(title)
    tl = clean_title.lower()
    reg_l = (region or "").lower()
    slug = extract_fb_group_slug(url)
    combined_geo = f"{tl} {reg_l}"

    # Hard non-property & mixed-FJB guard -> floor 15
    if FB_SUSPICIOUS_SLUG_RE.search(slug) or FB_SUSPICIOUS_SLUG_RE.search(discovery_reason or ""):
        return 15, ["HARD_REJECT:suspicious_slug"]
    if _any_match(FB_NON_PROPERTY_HARD_REJECT, tl):
        return 15, ["HARD_REJECT:non_property_fjb"]
    if not _any_match(FB_PROPERTY_REQUIRED_PATTERNS, tl) and not FB_BROKER_SLUG_RE.search(slug):
        return 15, ["HARD_REJECT:no_property_keyword"]

    score = 32
    reasons: list[str] = []

    # 1. Broker / Agent / Co-Broke / High-Value Asset Bonus (+30 max, +2 combo)
    is_core_broker = _any_match(FB_CORE_BROKER_PATTERNS, tl) or bool(FB_BROKER_SLUG_RE.search(slug))
    is_broad_broker = _any_match(FB_BROAD_BROKER_PATTERNS, tl)
    is_hv_asset = _any_match(FB_HIGH_VALUE_ASSET_PATTERNS, tl)

    if is_core_broker:
        score += 30
        reasons.append("broker_community(+30)")
        if is_hv_asset:
            score += 2
            reasons.append("hv_asset_combo(+2)")
    elif is_hv_asset:
        score += 26
        reasons.append("hv_asset(+26)")
    elif is_broad_broker:
        score += 26
        reasons.append("broad_property_network(+26)")

    # 2. Tier-1 / National Broker / Tier-2 Geo Bonus (+22 / +20 / +16 / +12 / +10)
    if _any_match(FB_TIER1_METRO_PATTERNS, combined_geo):
        score += 22
        reasons.append("tier1_metro(+22)")
    elif _any_match(FB_NATIONAL_PATTERNS, combined_geo) and is_core_broker:
        score += 20
        reasons.append("national_broker(+20)")
    elif _any_match(FB_NATIONAL_PATTERNS, combined_geo) and is_broad_broker:
        score += 16
        reasons.append("national_property(+16)")
    elif _any_match(FB_TIER2_METRO_PATTERNS, combined_geo):
        score += 12
        reasons.append("tier2_metro(+12)")
    elif _any_match(FB_NATIONAL_PATTERNS, combined_geo):
        score += 10
        reasons.append("national(+10)")

    # 3. High-Yield Query Mode Bonus (+14 for wa/08/shm, +8 for agen so wa runs first)
    if job_type == "fb_group_search":
        qparam = (parse_qs(urlparse(url or "").query).get("q") or [""])[0].lower()
        if qparam in {"wa", "08", "shm"}:
            score += 14
            reasons.append(f"query_{qparam}(+14)")
        elif qparam == "agen":
            score += 8
            reasons.append("query_agen(+8)")
        else:
            score += 6
            reasons.append(f"query_{qparam or 'other'}(+6)")

    # 4. Noise / Low-Yield Penalty (-18, plus -10 anti-broker)
    if _any_match(FB_NOISE_PATTERNS, tl):
        score -= 18
        reasons.append("noise(-18)")
    if _any_match(FB_ANTI_BROKER_PATTERNS, tl):
        score -= 10
        reasons.append("anti_broker(-10)")

    # Caution on repurposed non-property slugs (e.g. propertycryptootomoti)
    if FB_CAUTION_SLUG_RE.search(slug):
        score -= 8
        reasons.append("repurposed_slug_caution(-8)")

    # 5. Marginal Saturation Adjustment (prefer fresh unscraped groups before 3rd/4th passes)
    if prior_succeeded_count >= 2:
        score -= 5
        reasons.append(f"repeat_group_x{prior_succeeded_count}(-5)")
    elif prior_succeeded_count == 1:
        score -= 2
        reasons.append("repeat_group_x1(-2)")

    score = max(15, min(98, score))
    return score, reasons


# =============================================================================
# DB Read / Atomic Priority Update
# =============================================================================

def open_wal_conn(db_path: Path, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30.0)
    else:
        conn = sqlite3.connect(str(db_path), timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=15000;")
    return conn


def tier_bucket(p: int) -> str:
    if p >= 90:
        return "90-99"
    if p >= 75:
        return "75-89"
    if p >= 60:
        return "60-74"
    if p >= 40:
        return "40-59"
    return "<40"


def run_prioritizer(args: argparse.Namespace) -> None:
    db_path = Path(args.db)
    if not db_path.exists():
        raise FileNotFoundError(f"Collector DB not found: {db_path}")

    platforms = ["agency_web", "facebook"] if args.platform == "all" else [args.platform]

    # Step 1: Read queued jobs + Facebook prior succeeded group counts (read-only)
    ro_conn = open_wal_conn(db_path, readonly=True)
    try:
        agency_rows = []
        if "agency_web" in platforms:
            agency_rows = ro_conn.execute(
                """
                SELECT j.job_id, j.job_type, j.priority, j.available_at,
                       s.canonical_url, s.title, s.region, s.discovery_reason
                FROM crawl_job j
                LEFT JOIN source s ON s.source_id = j.source_id
                WHERE j.platform = 'agency_web' AND j.status = 'queued'
                """
            ).fetchall()

        fb_rows = []
        fb_prior_done: dict[str, int] = {}
        if "facebook" in platforms:
            for r in ro_conn.execute(
                """
                SELECT s.canonical_url, COUNT(*) AS cnt
                FROM crawl_job j
                JOIN source s ON s.source_id = j.source_id
                WHERE j.platform = 'facebook' AND j.status = 'succeeded'
                  AND j.job_type IN ('fb_group_feed', 'fb_group_search')
                GROUP BY s.canonical_url
                """
            ):
                base = extract_fb_group_base_url(r["canonical_url"] or "")
                if base:
                    fb_prior_done[base] = fb_prior_done.get(base, 0) + int(r["cnt"])

            fb_rows = ro_conn.execute(
                """
                SELECT j.job_id, j.job_type, j.priority, j.available_at,
                       s.canonical_url, s.title, s.region, s.discovery_reason
                FROM crawl_job j
                LEFT JOIN source s ON s.source_id = j.source_id
                WHERE j.platform = 'facebook' AND j.status = 'queued'
                """
            ).fetchall()
    finally:
        ro_conn.close()

    # Step 2: Load or fetch Groperti directory index if any queued Groperti jobs exist
    groperti_index: dict[str, dict[str, Any]] = {}
    has_groperti = any("groperti.com" in (r["canonical_url"] or "").lower() for r in agency_rows)
    if has_groperti:
        groperti_index = load_or_fetch_groperti_index(
            Path(args.groperti_cache),
            refresh=args.refresh_groperti,
            concurrency=args.concurrency,
        )

    # Step 3: Compute new priorities
    agency_updates: list[tuple[int, str]] = []
    agency_scored: list[dict[str, Any]] = []
    agency_tiers: Counter[str] = Counter()
    agency_host_tiers: Counter[tuple[str, str]] = Counter()

    for r in agency_rows:
        url = r["canonical_url"] or ""
        title = r["title"] or ""
        new_p, reason, meta = score_agency_web_job(url, title, groperti_index)
        agency_updates.append((new_p, r["job_id"]))
        agency_tiers[tier_bucket(new_p)] += 1
        agency_host_tiers[(meta.get("host", ""), tier_bucket(new_p))] += 1
        agency_scored.append(
            {
                "job_id": r["job_id"],
                "old_priority": r["priority"],
                "priority": new_p,
                "available_at": r["available_at"],
                "url": url,
                "title": title,
                "reason": reason,
                "meta": meta,
            }
        )

    fb_updates: list[tuple[int, str]] = []
    fb_scored: list[dict[str, Any]] = []
    fb_tiers: Counter[str] = Counter()

    for r in fb_rows:
        url = r["canonical_url"] or ""
        title = r["title"] or ""
        region = r["region"] or ""
        base_url = extract_fb_group_base_url(url)
        prior_cnt = fb_prior_done.get(base_url, 0)
        new_p, reasons = score_facebook_job(
            r["job_type"], url, title, region, r["discovery_reason"] or "", prior_succeeded_count=prior_cnt
        )
        fb_updates.append((new_p, r["job_id"]))
        fb_tiers[tier_bucket(new_p)] += 1
        fb_scored.append(
            {
                "job_id": r["job_id"],
                "job_type": r["job_type"],
                "old_priority": r["priority"],
                "priority": new_p,
                "available_at": r["available_at"],
                "url": url,
                "base_url": base_url,
                "title": title,
                "clean_title": clean_fb_group_title(title),
                "region": region,
                "reasons": reasons,
            }
        )

    # Step 4: Apply atomically if --apply
    applied_agency = 0
    applied_fb = 0
    if args.apply:
        rw_conn = open_wal_conn(db_path, readonly=False)
        try:
            rw_conn.execute("BEGIN IMMEDIATE;")
            if agency_updates:
                cur = rw_conn.executemany(
                    "UPDATE crawl_job SET priority = ? WHERE job_id = ? AND status = 'queued'",
                    agency_updates,
                )
                applied_agency = cur.rowcount
            if fb_updates:
                cur = rw_conn.executemany(
                    "UPDATE crawl_job SET priority = ? WHERE job_id = ? AND status = 'queued'",
                    fb_updates,
                )
                applied_fb = cur.rowcount
            rw_conn.execute("COMMIT;")
        except Exception:
            try:
                rw_conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise
        finally:
            rw_conn.close()

    # Step 5: Print structured report
    mode_lbl = "APPLIED" if args.apply else "DRY-RUN"
    print(f"\n==================== QUEUE PRIORITIZATION ({mode_lbl}) ====================")

    if "agency_web" in platforms:
        print(f"\n[agency_web] Scored: {len(agency_scored)} | Updated (status='queued'): {applied_agency if args.apply else 'dry-run'}")
        print("  Priority Tiers:")
        for b in ["90-99", "75-89", "60-74", "40-59", "<40"]:
            print(f"    {b:6s}: {agency_tiers[b]}")
        print("  Host x Tier Breakdown:")
        for (h, b), cnt in sorted(agency_host_tiers.items(), key=lambda x: (-x[1], x[0])):
            print(f"    {h:28s} {b:6s}: {cnt}")

        # Exact claim order: priority DESC, available_at ASC, job_id ASC
        agency_scored.sort(key=lambda x: (-x["priority"], x["available_at"], x["job_id"]))
        top_n = max(15, args.top_audit)
        print(f"\n  TOP {min(top_n, len(agency_scored))} NEW HEAD OF QUEUE (agency_web, exact claim order):")
        for idx, item in enumerate(agency_scored[:top_n], start=1):
            m = item["meta"]
            label = m.get("name") or item["title"]
            ag = f" ({m['agency_name']})" if m.get("agency_name") else ""
            loc = f" | {m['location']}" if m.get("location") else ""
            print(f"    {idx:3d}. [P={item['priority']:2d}] {label}{ag}{loc} | {item['url']} | {item['reason']}")

    if "facebook" in platforms:
        print(f"\n[facebook] Scored: {len(fb_scored)} | Updated (status='queued'): {applied_fb if args.apply else 'dry-run'}")
        print("  Priority Tiers:")
        for b in ["90-99", "75-89", "60-74", "40-59", "<40"]:
            print(f"    {b:6s}: {fb_tiers[b]}")

        fb_scored.sort(key=lambda x: (-x["priority"], x["available_at"], x["job_id"]))
        print("\n  TOP 25 NEW HEAD OF QUEUE (facebook jobs, exact claim order):")
        for idx, item in enumerate(fb_scored[:25], start=1):
            print(
                f"    {idx:3d}. [P={item['priority']:2d}] [{item['region'][:16]:16s}] "
                f"{item['title'][:65]:65s} | {item['url']} | {','.join(item['reasons'])}"
            )

        if args.top_audit > 0:
            seen_g: set[str] = set()
            distinct_top: list[dict[str, Any]] = []
            for item in fb_scored:
                bu = item["base_url"] or item["job_id"]
                if bu in seen_g:
                    continue
                seen_g.add(bu)
                distinct_top.append(item)
                if len(distinct_top) >= args.top_audit:
                    break
            print(f"\n  AUDIT TOP {len(distinct_top)} HIGHEST-SCORING DISTINCT FACEBOOK GROUPS:")
            for idx, item in enumerate(distinct_top, start=1):
                print(
                    f"    {idx:3d}. [P={item['priority']:2d}] [{item['region'][:16]:16s}] "
                    f"{item['clean_title'][:65]:65s} | {','.join(item['reasons'])}"
                )


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Prioritize facebook and agency_web queued jobs by potential yield.")
    ap.add_argument("--db", default=str(DEFAULT_DB_PATH), help="Path to collector.db")
    ap.add_argument("--groperti-cache", default=str(DEFAULT_GROPERTI_CACHE), help="Path to Groperti directory JSON cache")
    ap.add_argument("--refresh-groperti", action="store_true", help="Force live polite fetch of Groperti directory pages")
    ap.add_argument("--concurrency", type=int, default=6, help="Bounded HTTP concurrency (1..6) for Groperti directory")
    ap.add_argument("--platform", choices=["all", "facebook", "agency_web"], default="all")
    ap.add_argument("--top-audit", type=int, default=30, help="Number of top jobs/groups to print for inspection")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="Apply priority updates to queued jobs in DB")
    mode.add_argument("--dry-run", action="store_true", help="Preview scores without writing to DB (default)")
    return ap.parse_args()


if __name__ == "__main__":
    run_prioritizer(parse_args())
