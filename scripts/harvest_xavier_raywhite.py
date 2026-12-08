"""Exhaustive National Harvester for Ray White Indonesia & Xavier Marks Indonesia.

Strictly read-only against public HTTP endpoints (no login, no OTP, no CAPTCHA bypass):
1. Ray White Indonesia: sweeps all office pages https://www.raywhite.co.id/office/<1..360>/x
   and extracts every active Marketing Executive (name, mobile phone, email, branch, profile URL).
2. Xavier Marks Indonesia:
   a) Sweeps directory metadata https://www.xaviermarks.com/agent/?page=1..287 + 72 office pages
      from https://xaviermarks.com/sitemaps-office.xml for exact branch + Total Listing count.
   b) Streams the first 1024 bytes of public vCards https://www.xaviermarks.com/qr/getvcard?id=<1400..11300>
      for every active Xavier Marks agent (name, mobile phone, email, profile URL), enriched with
      exact branch + listing count metadata.
3. Ingests every agent natively through CollectorDB + EvidenceStore + EntityResolver (identical
   to r123_collector.worker), with full deduplication and HQ hotline filtering.
"""
from __future__ import annotations

import asyncio
import json
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup

from r123_collector.account_index import AccountIndexService
from r123_collector.adapters.agency_web import (
    ADAPTER_VERSION as AGENCY_ADAPTER_VERSION,
    parse_agency_directory_html,
    parse_xaviermarks_directory_html,
    parse_xaviermarks_vcard,
)
from r123_collector.config import load_config
from r123_collector.db import CollectorDB, utc_iso
from r123_collector.evidence import EvidenceStore
from r123_collector.extractors import INDONESIAN_CITIES
from r123_collector.resolver import EntityResolver

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8",
}


def infer_city(text: str) -> str:
    low = (text or "").lower()
    for city in INDONESIAN_CITIES:
        if city.lower() in low:
            return city
    return "Indonesia"


def ingest_messages(
    db: CollectorDB,
    evidence: EvidenceStore,
    resolver: EntityResolver,
    *,
    canonical_source_id: str,
    canonical_url: str,
    title: str,
    region: str,
    messages: list[dict[str, Any]],
    window_key: str,
) -> tuple[int, int]:
    src = db.upsert_source(
        platform="agency_web",
        canonical_source_id=canonical_source_id,
        canonical_url=canonical_url,
        source_type="agency_web_directory",
        title=title,
        region=region,
        discovery_depth=0,
        discovery_reason="prio1_xavier_raywhite",
    )
    job, _ = db.enqueue_job(
        source_id=src["source_id"],
        platform="agency_web",
        canonical_source_id=canonical_source_id,
        job_type="agency_web_directory",
        window_key=window_key,
        adapter_version=AGENCY_ADAPTER_VERSION,
        priority=100,
    )
    job_id = job["job_id"]
    posts_ok = 0
    contacts_ok = 0
    for msg in messages:
        blob_meta = evidence.write_json_blob(
            {
                "platform": "agency_web",
                "source_url": canonical_url,
                "post_url": msg.get("post_url", ""),
                "author": msg.get("author", ""),
                "text": msg.get("text", ""),
                "captured_at": utc_iso(),
                "adapter_version": AGENCY_ADAPTER_VERSION,
            }
        )
        blob_id = db.register_evidence_blob(blob_meta)
        res = resolver.ingest_extracted_post(
            platform="agency_web",
            source_id=src["source_id"],
            job_id=job_id,
            post_url=msg.get("post_url") or canonical_url,
            author_platform_id=msg.get("author_platform_id") or "",
            author_name=msg.get("author") or "",
            profile_url=msg.get("profile_url") or msg.get("post_url") or canonical_url,
            declared_listing_count=msg.get("declared_listing_count"),
            text=msg.get("text") or "",
            links=msg.get("links") or [],
            published_at_raw="",
            discovery_city=infer_city(msg.get("text", "") + " " + region),
            blob_id=blob_id,
            adapter_version=AGENCY_ADAPTER_VERSION,
        )
        posts_ok += 1
        contacts_ok += int(res.get("contacts_found") or 0)

    with db.connect(immediate=True) as conn:
        conn.execute(
            """
            UPDATE crawl_job
            SET status = 'succeeded',
                checkpoint_json = ?,
                last_error = '',
                updated_at = ?
            WHERE job_id = ?
            """,
            (
                json.dumps({"posts_processed": posts_ok, "contacts_extracted": contacts_ok}),
                utc_iso(),
                job_id,
            ),
        )
    return posts_ok, contacts_ok


async def harvest_raywhite(
    db: CollectorDB,
    evidence: EvidenceStore,
    resolver: EntityResolver,
    window_key: str,
    max_office_id: int = 360,
) -> dict[str, Any]:
    t0 = time.time()
    sem = asyncio.Semaphore(8)
    limits = httpx.Limits(max_connections=16, max_keepalive_connections=8)

    async def fetch_office(client: httpx.AsyncClient, oid: int) -> tuple[int, str, str] | None:
        url = f"https://www.raywhite.co.id/office/{oid}/x"
        async with sem:
            for attempt in range(3):
                try:
                    r = await client.get(url)
                    if r.status_code == 200 and f"/office/{oid}/" in str(r.url):
                        return (oid, str(r.url), r.text)
                    if r.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                        await asyncio.sleep(1.5 * (attempt + 1))
                        continue
                    return None
                except Exception:
                    if attempt < 2:
                        await asyncio.sleep(1.5 * (attempt + 1))
            return None

    print(f"[Ray White] Sweeping office IDs 1..{max_office_id}...", flush=True)
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True, headers=HEADERS, limits=limits) as client:
        results = await asyncio.gather(*(fetch_office(client, i) for i in range(1, max_office_id + 1)))

    live_offices = [r for r in results if r is not None]
    print(f"[Ray White] Found {len(live_offices)} live offices in {time.time()-t0:.1f}s. Ingesting...", flush=True)

    total_agents = 0
    total_contacts = 0
    unique_phones: set[str] = set()
    for idx, (oid, final_url, html) in enumerate(live_offices, 1):
        parsed = parse_agency_directory_html(html, final_url)
        msgs = parsed.get("messages") or []
        if not msgs:
            continue
        title = parsed.get("title") or f"Ray White Office {oid}"
        region = infer_city(title)
        for m in msgs:
            for lk in m.get("links") or []:
                if "wa.me/" in lk.get("url", ""):
                    unique_phones.add(lk["url"].split("wa.me/")[-1])
        p_ok, c_ok = ingest_messages(
            db,
            evidence,
            resolver,
            canonical_source_id=f"raywhite_office:{oid}",
            canonical_url=final_url,
            title=title,
            region=region,
            messages=msgs,
            window_key=window_key,
        )
        total_agents += p_ok
        total_contacts += c_ok
        if idx % 30 == 0 or idx == len(live_offices):
            print(
                f"  [Ray White] Ingested {idx}/{len(live_offices)} offices | "
                f"agents={total_agents}, unique_mobile={len(unique_phones)}",
                flush=True,
            )

    return {
        "live_offices": len(live_offices),
        "agents_ingested": total_agents,
        "contacts_ingested": total_contacts,
        "unique_mobile_phones": len(unique_phones),
        "elapsed_sec": round(time.time() - t0, 1),
    }


async def harvest_xaviermarks(
    db: CollectorDB,
    evidence: EvidenceStore,
    resolver: EntityResolver,
    window_key: str,
    id_start: int = 1400,
    id_end: int = 11350,
) -> dict[str, Any]:
    t0 = time.time()
    limits = httpx.Limits(max_connections=30, max_keepalive_connections=20)
    dir_meta: dict[str, dict[str, Any]] = {}

    async with httpx.AsyncClient(timeout=25.0, follow_redirects=True, headers=HEADERS, limits=limits) as client:
        # 1. Detect max page count on /agent and scrape all directory pages for branch + listing counts
        r1 = await client.get("https://www.xaviermarks.com/agent/?page=1")
        page_nums = [int(x) for x in re.findall(r"/agent/\?page=(\d+)", r1.text)]
        max_page = max(page_nums) if page_nums else 287
        dir_meta.update(parse_xaviermarks_directory_html(r1.text, str(r1.url)))
        print(f"[Xavier Marks] Scraping directory metadata pages 1..{max_page}...", flush=True)

        sem_dir = asyncio.Semaphore(15)

        async def fetch_dir_page(p: int) -> dict[str, dict[str, Any]]:
            async with sem_dir:
                for attempt in range(2):
                    try:
                        r = await client.get(f"https://www.xaviermarks.com/agent/?page={p}")
                        if r.status_code == 200:
                            return parse_xaviermarks_directory_html(r.text, str(r.url))
                    except Exception:
                        if attempt == 0:
                            await asyncio.sleep(0.8)
                return {}

        dir_pages = await asyncio.gather(*(fetch_dir_page(p) for p in range(2, max_page + 1)))
        for d in dir_pages:
            dir_meta.update(d)
        print(
            f"[Xavier Marks] Directory metadata collected: {len(dir_meta)} agent slugs "
            f"in {time.time()-t0:.1f}s.",
            flush=True,
        )

        # 2. Also enrich missing branches from 72 office pages in sitemaps-office.xml
        try:
            r_osm = await client.get("https://xaviermarks.com/sitemaps-office.xml")
            office_urls = [
                u.replace("https://xaviermarks.com", "https://www.xaviermarks.com")
                for u in re.findall(r"<loc>(.*?)</loc>", r_osm.text)
            ]
            print(f"[Xavier Marks] Enriching branch metadata from {len(office_urls)} office pages...", flush=True)

            async def fetch_xm_office(u: str) -> tuple[str, list[str]]:
                async with sem_dir:
                    try:
                        ro = await client.get(u)
                        if ro.status_code != 200:
                            return ("", [])
                        so = BeautifulSoup(ro.text, "html.parser")
                        h = so.select_one("h1, h2, title")
                        bname = re.sub(r"«.*$", "", h.get_text(" ", strip=True) if h else "").strip()
                        slugs = []
                        for a in so.select(".agent-card-content a[href], .agent-name a[href]"):
                            pu = urljoin(u, a.get("href") or "")
                            sl = urlparse(pu).path.strip("/").lower()
                            if sl and "/" not in sl:
                                slugs.append(sl)
                        return (bname, slugs)
                    except Exception:
                        return ("", [])

            off_res = await asyncio.gather(*(fetch_xm_office(u) for u in office_urls))
            enriched = 0
            for bname, slugs in off_res:
                if not bname:
                    continue
                for sl in slugs:
                    if sl not in dir_meta:
                        dir_meta[sl] = {
                            "name": "",
                            "branch": bname,
                            "declared_listing_count": None,
                            "profile_url": f"https://www.xaviermarks.com/{sl}",
                        }
                        enriched += 1
            print(f"[Xavier Marks] Office pages added {enriched} extra branch slugs (total={len(dir_meta)}).", flush=True)
        except Exception as exc:
            print(f"[Xavier Marks] Office sitemap enrich skipped: {exc}", flush=True)

        # 3. Stream public vCards id=id_start..id_end (only first 1024 bytes per request!)
        print(f"[Xavier Marks] Streaming public vCards id={id_start}..{id_end}...", flush=True)
        sem_vc = asyncio.Semaphore(20)
        batch_size = 500
        total_valid_vcards = 0
        total_ingested = 0
        total_contacts = 0
        unique_phones: set[str] = set()

        async def fetch_vcard(vid: int) -> dict[str, Any] | None:
            url = f"https://www.xaviermarks.com/qr/getvcard?id={vid}"
            async with sem_vc:
                for attempt in range(2):
                    try:
                        async with client.stream("GET", url) as r:
                            if r.status_code != 200:
                                return None
                            buf = b""
                            async for chunk in r.aiter_bytes():
                                buf += chunk
                                if len(buf) >= 1024 or b"END:VCARD" in buf or b"Something Wrong" in buf:
                                    break
                        txt = buf.decode("utf-8", errors="ignore")
                        if "BEGIN:VCARD" not in txt[:120]:
                            return None
                        parsed = parse_xaviermarks_vcard(txt, url, dir_meta=dir_meta)
                        msgs = parsed.get("messages") or []
                        return msgs[0] if msgs else None
                    except Exception:
                        if attempt == 0:
                            await asyncio.sleep(0.5)
                return None

        for b_start in range(id_start, id_end + 1, batch_size):
            b_end = min(id_end, b_start + batch_size - 1)
            res = await asyncio.gather(*(fetch_vcard(i) for i in range(b_start, b_end + 1)))
            msgs = [m for m in res if m is not None]
            total_valid_vcards += len(msgs)
            if msgs:
                for m in msgs:
                    for lk in m.get("links") or []:
                        if "wa.me/" in lk.get("url", ""):
                            unique_phones.add(lk["url"].split("wa.me/")[-1])
                p_ok, c_ok = ingest_messages(
                    db,
                    evidence,
                    resolver,
                    canonical_source_id=f"xaviermarks_vcard_batch:{b_start}-{b_end}",
                    canonical_url=f"https://www.xaviermarks.com/agent?vcard_batch={b_start}-{b_end}",
                    title=f"Xavier Marks Agents vCard {b_start}-{b_end}",
                    region="Indonesia",
                    messages=msgs,
                    window_key=window_key,
                )
                total_ingested += p_ok
                total_contacts += c_ok
            print(
                f"  [Xavier Marks] Batch {b_start}..{b_end} | valid={len(msgs):3d} | "
                f"cum_agents={total_ingested:5d} | unique_mobile={len(unique_phones):5d} | "
                f"elapsed={time.time()-t0:.1f}s",
                flush=True,
            )

    return {
        "dir_meta_slugs": len(dir_meta),
        "valid_vcards": total_valid_vcards,
        "agents_ingested": total_ingested,
        "contacts_ingested": total_contacts,
        "unique_mobile_phones": len(unique_phones),
        "elapsed_sec": round(time.time() - t0, 1),
    }


async def main() -> None:
    cfg = load_config(Path("config.yaml"))
    db = CollectorDB(Path(cfg.paths.db_path))
    evidence = EvidenceStore(Path(cfg.paths.evidence_dir))
    account_index = AccountIndexService(db, cfg.account_index)
    resolver = EntityResolver(db, account_index=account_index)
    window_key = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    only = set(sys.argv[1:])
    summary: dict[str, Any] = {}
    if not only or "raywhite" in only:
        summary["raywhite"] = await harvest_raywhite(db, evidence, resolver, window_key)
    if not only or "xaviermarks" in only:
        summary["xaviermarks"] = await harvest_xaviermarks(db, evidence, resolver, window_key)

    print("\n=== HARVEST COMPLETE ===", flush=True)
    print(json.dumps(summary, indent=2, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
