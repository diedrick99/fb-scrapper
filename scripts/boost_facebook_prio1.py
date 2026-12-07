"""Facebook Prio-1 Optimizer & Goldmine Booster.

1. Identifies proven public high-yield Facebook property groups (>= 35 contacts extracted)
   and enqueues high-purity /search?q=shm (P=99) & /search?q=kpr (P=96) sweeps plus boosts
   their remaining feed/wa jobs to P=98-99.
2. Enqueues missing high-signal broker/co-broke fb_groups_search discovery queries (P=92).
3. Demotes queued sibling jobs belonging to already-confirmed 0-post private/dead groups (P=5)
   and lowers low-yield q=agen searches below high-yield feed/wa/shm sweeps.
4. Resets retry_wait Facebook jobs cleanly so the latest fixed worker picks them up immediately.
"""
from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote_plus

from r123_collector.config import load_config
from r123_collector.db import CollectorDB
from r123_collector.normalizer import extract_canonical_source_id

TIER1_BROKER_RE = re.compile(
    r"\b(?:broker|agen\s*propert|agent\s*propert|marketing\s*propert|jaringan\s*propert|"
    r"bursa\s*propert|co[\s-]?broke|cobroke|forumbroker|listings|investor.*propert|gudang\s*propert)\b",
    re.I,
)
METRO_CITY_RE = re.compile(
    r"\b(?:jakarta|jaksel|jakbar|jaktim|jakut|jakpus|jabodetabek|tangerang|tangsel|bsd|bintaro|"
    r"serpong|bekasi|cikarang|depok|bogor|cibubur|cibinong|surabaya|sidoarjo|gresik|malang|batu|"
    r"bandung|cimahi|bali|denpasar|canggu|ubud|semarang|jogja|yogyakarta|sleman|solo|surakarta|"
    r"medan|makassar|batam|palembang|pekanbaru|balikpapan|samarinda|banjarmasin|pontianak|"
    r"manado|lombok|mataram|cirebon|karawang|purwokerto|lampung|indonesia|nasional)\b",
    re.I,
)
NOISE_FJB_RE = re.compile(
    r"\b(?:fjb|elektronik|hp\s*bekas|motor|mobil|lowongan|loker|kuliner|baju|pakaian|sepatu|kosmetik|curhat)\b",
    re.I,
)

FRESH_BROKER_SEARCH_QUERIES = [
    ("co broke properti indonesia", "Nasional"),
    ("agen properti jakarta selatan", "Jakarta"),
    ("agen properti tangerang bsd bintaro", "Tangerang"),
    ("agen properti bekasi depok bogor", "Jabodetabek"),
    ("agen properti surabaya sidoarjo", "Surabaya"),
    ("agen properti bandung", "Bandung"),
    ("agen properti bali denpasar", "Bali"),
    ("agen properti medan batam", "Medan"),
    ("agen properti makassar balikpapan", "Makassar"),
    ("agen properti palembang pekanbaru", "Palembang"),
    ("marketing properti indonesia", "Nasional"),
    ("listing properti broker indonesia", "Nasional"),
]


def main() -> None:
    cfg = load_config(Path("config.yaml"))
    db = CollectorDB(Path(cfg.paths.db_path))
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    window_key = now_iso[:10]

    con = sqlite3.connect(cfg.paths.db_path, timeout=30)
    cur = con.cursor()

    rows = cur.execute(
        """
        SELECT cj.job_type, s.title, s.region, s.canonical_url, cj.checkpoint_json
        FROM crawl_job cj
        JOIN source s ON s.source_id = cj.source_id
        WHERE s.platform = 'facebook' AND cj.status = 'succeeded'
        """
    ).fetchall()

    best_by_gid: dict[str, dict] = {}
    ever_nonzero_gids: set[str] = set()
    zero_gids: set[str] = set()

    for jt, title, reg, url, cp_raw in rows:
        cp = json.loads(cp_raw or "{}")
        posts = int(cp.get("posts_processed") or 0)
        contacts = int(cp.get("contacts_extracted") or 0)
        m = re.search(r"/groups/([^/?]+)", url)
        if not m:
            continue
        gid = m.group(1)
        clean_title = re.sub(r"\s*\[cari:.*?\]\s*$", "", title or "").strip()
        if posts > 0 or contacts > 0:
            ever_nonzero_gids.add(gid)
        elif jt in ("fb_group_feed", "fb_group_search"):
            zero_gids.add(gid)
        if contacts >= 35:
            prev = best_by_gid.get(gid)
            if not prev or contacts > prev["contacts"]:
                best_by_gid[gid] = {
                    "gid": gid,
                    "contacts": contacts,
                    "title": clean_title or gid,
                    "region": reg or "",
                    "base_url": f"https://www.facebook.com/groups/{gid}",
                }

    confirmed_dead_gids = zero_gids - ever_nonzero_gids
    con.close()

    # 1. Enqueue high-purity q=shm (P=99) & q=kpr (P=96) on all proven public mega groups
    added_shm = 0
    added_kpr = 0
    for gid, info in sorted(best_by_gid.items(), key=lambda kv: -kv[1]["contacts"]):
        for q_term, prio in (("shm", 99), ("kpr", 96)):
            search_url = f"{info['base_url']}/search/?q={q_term}"
            try:
                canon_id, canon_url = extract_canonical_source_id("facebook", search_url)
            except ValueError:
                continue
            src = db.upsert_source(
                platform="facebook",
                canonical_source_id=canon_id,
                canonical_url=canon_url,
                source_type="facebook_group_search",
                title=f"{info['title']} [cari: {q_term}]",
                region=info["region"],
                discovery_depth=1,
                discovery_reason=f"prio1_goldmine_{q_term}:{gid}",
            )
            _, created = db.enqueue_job(
                source_id=src["source_id"],
                platform="facebook",
                canonical_source_id=canon_id,
                job_type="fb_group_search",
                window_key=window_key,
                adapter_version="fb_dom_v2",
                priority=prio,
                max_attempts=cfg.pipeline.max_job_attempts,
            )
            if created:
                if q_term == "shm":
                    added_shm += 1
                else:
                    added_kpr += 1

    # 2. Enqueue missing high-signal broker fb_groups_search discovery queries
    added_disc = 0
    for q_text, region in FRESH_BROKER_SEARCH_QUERIES:
        url = f"https://www.facebook.com/search/groups/?q={quote_plus(q_text)}"
        try:
            canon_id, canon_url = extract_canonical_source_id("facebook", url)
        except ValueError:
            continue
        src = db.upsert_source(
            platform="facebook",
            canonical_source_id=canon_id,
            canonical_url=canon_url,
            source_type="facebook_groups_search",
            title=f"Cari Grup: {q_text}",
            region=region,
            discovery_depth=0,
            discovery_reason="prio1_broker_group_discovery",
        )
        _, created = db.enqueue_job(
            source_id=src["source_id"],
            platform="facebook",
            canonical_source_id=canon_id,
            job_type="fb_groups_search",
            window_key=window_key,
            adapter_version="fb_dom_v2",
            priority=92,
            max_attempts=cfg.pipeline.max_job_attempts,
        )
        if created:
            added_disc += 1

    # 3. Reprioritize all queued FB jobs & recover retry_wait FB jobs
    con = sqlite3.connect(cfg.paths.db_path, timeout=30)
    cur = con.cursor()
    queued = cur.execute(
        """
        SELECT cj.job_id, cj.job_type, cj.status, cj.priority, s.title, s.region, s.canonical_url
        FROM crawl_job cj
        JOIN source s ON s.source_id = cj.source_id
        WHERE s.platform = 'facebook' AND cj.status IN ('queued', 'retry_wait')
        """
    ).fetchall()

    updates: list[tuple[int, str, str, str]] = []
    demoted_dead = 0
    boosted_goldmine = 0
    recovered_retry = 0

    for jid, jt, status, old_prio, title, region, url in queued:
        m = re.search(r"/groups/([^/?]+)", url)
        gid = m.group(1) if m else ""
        t = f"{title or ''} {region or ''} {url}"
        is_wa = "q=wa" in url.lower()
        is_shm = "q=shm" in url.lower()
        is_kpr = "q=kpr" in url.lower()
        is_agen = "q=agen" in url.lower()

        new_prio = old_prio
        if jt == "fb_groups_search":
            new_prio = 92
        elif gid and gid in confirmed_dead_gids:
            new_prio = 5
            demoted_dead += 1
        elif gid and gid in best_by_gid:
            if is_shm or is_wa:
                new_prio = 99
            elif jt == "fb_group_feed":
                new_prio = 98
            elif is_kpr:
                new_prio = 96
            else:
                new_prio = 78
            boosted_goldmine += 1
        elif NOISE_FJB_RE.search(title or "") and not TIER1_BROKER_RE.search(title or ""):
            new_prio = 12
        elif TIER1_BROKER_RE.search(t):
            if is_shm or is_wa or jt == "fb_group_feed":
                new_prio = 95 if METRO_CITY_RE.search(t) else 93
            elif is_agen:
                new_prio = 72
            else:
                new_prio = 88
        elif METRO_CITY_RE.search(t):
            if jt == "fb_group_feed":
                new_prio = 89
            elif is_wa or is_shm:
                new_prio = 88
            elif is_agen:
                new_prio = 65
            else:
                new_prio = 80
        else:
            if jt == "fb_group_feed":
                new_prio = 78
            elif is_wa or is_shm:
                new_prio = 76
            elif is_agen:
                new_prio = 55
            else:
                new_prio = 60

        new_status = "queued"
        if status == "retry_wait":
            recovered_retry += 1
            new_prio = max(new_prio, 94)

        if new_prio != old_prio or status != new_status:
            updates.append((new_prio, new_status, now_iso, jid))

    with con:
        cur.executemany(
            """
            UPDATE crawl_job
            SET priority = ?, status = ?, available_at = ?, updated_at = ?, last_error = NULL
            WHERE job_id = ?
            """,
            [(p, st, ts, ts, jid) for p, st, ts, jid in updates],
        )

    top15 = cur.execute(
        """
        SELECT cj.priority, cj.job_type, s.region, s.title, s.canonical_url
        FROM crawl_job cj JOIN source s ON s.source_id = cj.source_id
        WHERE s.platform = 'facebook' AND cj.status = 'queued'
        ORDER BY cj.priority DESC, cj.created_at ASC LIMIT 15
        """
    ).fetchall()
    con.close()

    print(
        json.dumps(
            {
                "proven_public_mega_groups": len(best_by_gid),
                "confirmed_dead_private_groups": len(confirmed_dead_gids),
                "added_goldmine_q_shm": added_shm,
                "added_goldmine_q_kpr": added_kpr,
                "added_broker_discovery_queries": added_disc,
                "boosted_goldmine_queued_jobs": boosted_goldmine,
                "demoted_dead_sibling_jobs_to_p5": demoted_dead,
                "recovered_retry_wait_jobs": recovered_retry,
                "total_fb_jobs_updated": len(updates),
                "new_head_top15": [
                    {"P": r[0], "type": r[1], "region": r[2], "title": (r[3] or "")[:48]}
                    for r in top15
                ],
            },
            indent=2,
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
