from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import random
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote

from r123_collector.account_index import AccountIndexService
from r123_collector.adapters.agency_web import (
    ADAPTER_VERSION as AGENCY_ADAPTER_VERSION,
    fetch_agency_directory_posts,
)
from r123_collector.adapters.facebook import (
    ADAPTER_VERSION as FB_ADAPTER_VERSION,
    FACEBOOK_ALLOWED_DOMAINS,
    expand_visible_posts,
    gentle_scroll,
    read_facebook_snapshot,
)
from r123_collector.browser_broker import BrowserBroker, BrowserInterruptedError
from r123_collector.config import AppConfig
from r123_collector.db import CollectorDB, StaleLeaseError, utc_iso
from r123_collector.evidence import DiskSpaceError, EvidenceStore
from r123_collector.normalizer import extract_canonical_source_id, mask_phone
from r123_collector.resolver import EntityResolver

logger = logging.getLogger("r123_collector")

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_LOGIN_REQUIRED = 2
EXIT_CHECKPOINT = 3
EXIT_PAUSED_OR_STALE = 4


class SingleAgentOrchestrator:
    """1-agent scraping runner implementing PLAN.md leasing, fencing, checkpoints, and outbox dispatch."""

    def __init__(
        self,
        cfg: AppConfig,
        db: CollectorDB,
        evidence: EvidenceStore,
        account_index: AccountIndexService | None = None,
    ) -> None:
        self.cfg = cfg
        self.db = db
        self.evidence = evidence
        self.account_index = account_index
        self.resolver = EntityResolver(db, account_index=account_index)
        self.worker_id = cfg.pipeline.worker_id

    def _stop_requested(self) -> tuple[bool, str]:
        if Path(self.cfg.paths.stop_file).exists():
            return True, f"STOP file detected at {self.cfg.paths.stop_file}"
        paused, reason = self.db.is_globally_paused()
        if paused:
            return True, f"Global pause active: {reason or 'operator pause'}"
        return False, ""

    def dispatch_pending_outbox(self) -> int:
        """Convert pending outbox events into idempotent downstream crawl jobs."""
        events = self.db.list_pending_outbox(limit=200)
        dispatched = 0
        for ev in events:
            payload = json.loads(ev["payload_json"])
            if ev["event_type"] == "DISCOVER_SOURCE":
                src = self.db.upsert_source(
                    platform=payload["platform"],
                    canonical_source_id=payload["canonical_source_id"],
                    canonical_url=payload["canonical_url"],
                    source_type=payload["source_type"],
                    title=payload.get("title", ""),
                    region=payload.get("region", ""),
                    discovery_depth=int(payload.get("discovery_depth", 1)),
                    parent_source_id=payload.get("parent_source_id"),
                    discovery_reason=payload.get("discovery_reason", "outbox_discovery"),
                )
                self.db.enqueue_job(
                    source_id=src["source_id"],
                    platform=payload["platform"],
                    canonical_source_id=payload["canonical_source_id"],
                    job_type=payload["job_type"],
                    window_key=payload["window_key"],
                    adapter_version=payload.get("adapter_version", FB_ADAPTER_VERSION),
                    priority=int(payload.get("priority", 18)),
                    max_attempts=self.cfg.pipeline.max_job_attempts,
                )
            self.db.mark_outbox_dispatched(ev["event_id"])
            dispatched += 1
        return dispatched

    async def _run_facebook_job(
        self,
        broker: BrowserBroker,
        job: dict[str, Any],
        source: dict[str, Any],
        max_scrolls: int,
    ) -> tuple[str, dict[str, Any], list[dict[str, Any]], str]:
        """Execute one leased Facebook crawl job under strict tab reservation & fencing."""
        url = source["canonical_url"]
        res_id = broker.reserve_work_tab(
            job_id=job["job_id"],
            worker_id=self.worker_id,
            lease_generation=int(job["lease_generation"]),
            expected_url=url,
            ttl_seconds=self.cfg.pipeline.lease_seconds,
        )
        checkpoint = json.loads(job.get("checkpoint_json") or "{}")
        seen_hashes: set[str] = set(checkpoint.get("seen_hashes") or [])
        outbox_events: list[dict[str, Any]] = []
        posts_processed = 0
        contacts_extracted = 0
        new_sources_queued = 0
        consecutive_empty_steps = 0
        is_group_search_job = job["job_type"] == "fb_groups_search"
        effective_scrolls = min(max_scrolls, 8) if is_group_search_job else max_scrolls
        window_key = utc_iso()[:10]

        try:
            page = await broker.navigate(url, FACEBOOK_ALLOWED_DOMAINS)
            health = await broker.check_facebook_health()
            if health.status == "LOGIN_REQUIRED":
                return "paused_auth", checkpoint, [], health.detail
            if health.status == "CHECKPOINT_OR_CHALLENGE":
                self.db.set_source_health(source["source_id"], "paused_access")
                return "paused_access", checkpoint, [], health.detail

            for step in range(effective_scrolls):
                stopped, stop_reason = self._stop_requested()
                if stopped:
                    checkpoint["last_step"] = step
                    checkpoint["stopped_reason"] = stop_reason
                    return "retry_wait", checkpoint, [], stop_reason

                broker.assert_tab_matches_origin(url, FACEBOOK_ALLOWED_DOMAINS)
                alive = self.db.heartbeat_job(
                    job["job_id"],
                    self.worker_id,
                    int(job["lease_generation"]),
                    lease_seconds=self.cfg.pipeline.lease_seconds,
                    checkpoint={
                        "last_step": step,
                        "posts_processed": posts_processed,
                        "contacts_extracted": contacts_extracted,
                        "discovered_sources": new_sources_queued,
                    },
                )
                if not alive:
                    raise StaleLeaseError(f"Lost lease during step {step} on job {job['job_id']}")

                if not is_group_search_job:
                    await expand_visible_posts(page)
                snap = await read_facebook_snapshot(page)

                visible_articles = int(snap.get("visible_article_count") or 0)
                messages = snap.get("messages") or []
                if (
                    not is_group_search_job
                    and step == 0
                    and not messages
                    and re.search(
                        r"\b(?:this group is private|grup ini privat|grup privat|join this group to view|bergabung dengan grup ini untuk melihat)\b",
                        snap.get("heading_preview") or "",
                        re.I,
                    )
                ):
                    break
                if (
                    not is_group_search_job
                    and step == 0
                    and visible_articles >= 5
                    and (len(messages) / visible_articles) < self.cfg.pipeline.min_adapter_coverage_ratio
                ):
                    self.db.set_source_health(source["source_id"], "paused_quality")
                    return (
                        "paused_quality",
                        {"visible_articles": visible_articles, "extracted_messages": len(messages)},
                        [],
                        f"Adapter coverage dropped ({len(messages)}/{visible_articles} articles extracted).",
                    )

                new_in_step = 0
                for msg in messages:
                    content_hash = hashlib.sha256((msg.get("text") or "").encode("utf-8")).hexdigest()
                    if content_hash in seen_hashes:
                        continue
                    seen_hashes.add(content_hash)
                    new_in_step += 1

                    blob_meta = self.evidence.write_json_blob(
                        {
                            "platform": "facebook",
                            "source_url": url,
                            "post_url": msg.get("post_url", ""),
                            "author": msg.get("author", ""),
                            "author_platform_id": msg.get("author_platform_id", ""),
                            "published_at_raw": msg.get("published_at_raw", ""),
                            "text": msg.get("text", ""),
                            "captured_at": utc_iso(),
                            "adapter_version": FB_ADAPTER_VERSION,
                        }
                    )
                    blob_id = self.db.register_evidence_blob(blob_meta)
                    res = self.resolver.ingest_extracted_post(
                        platform="facebook",
                        source_id=source["source_id"],
                        job_id=job["job_id"],
                        post_url=msg.get("post_url") or url,
                        author_platform_id=msg.get("author_platform_id") or "",
                        author_name=msg.get("author") or "",
                        profile_url=msg.get("profile_url") or "",
                        text=msg.get("text") or "",
                        links=msg.get("links") or [],
                        published_at_raw=msg.get("published_at_raw") or "",
                        discovery_city=source.get("region") or "",
                        blob_id=blob_id,
                        adapter_version=FB_ADAPTER_VERSION,
                    )
                    posts_processed += 1
                    contacts_extracted += int(res.get("contacts_found") or 0)

                next_depth = int(source.get("discovery_depth", 0)) + 1
                discovered_in_step = 0
                if next_depth <= self.cfg.pipeline.max_discovery_depth:
                    for grp in snap.get("discovered_groups") or []:
                        if new_sources_queued >= self.cfg.pipeline.max_new_sources_per_job:
                            break
                        if not re.search(r"propert|rumah|tanah|ruko|jual|sewa|agen|broker", grp.get("title", ""), re.I):
                            continue
                        try:
                            canon_id, canon_url = extract_canonical_source_id("facebook", grp["url"])
                        except ValueError:
                            continue
                        is_agent_grp = bool(re.search(r"agen|broker|agent", grp.get("title", ""), re.I))
                        outbox_events.append(
                            {
                                "event_key": f"disc:{canon_id}:{window_key}",
                                "event_type": "DISCOVER_SOURCE",
                                "payload": {
                                    "platform": "facebook",
                                    "canonical_source_id": canon_id,
                                    "canonical_url": canon_url,
                                    "source_type": "facebook_group",
                                    "job_type": "fb_group_feed",
                                    "title": grp.get("title", ""),
                                    "region": source.get("region", ""),
                                    "discovery_depth": next_depth,
                                    "parent_source_id": source["source_id"],
                                    "discovery_reason": f"discovered_from:{source['canonical_source_id']}",
                                    "window_key": window_key,
                                    "adapter_version": FB_ADAPTER_VERSION,
                                    "priority": 26 if is_agent_grp else 21,
                                },
                            }
                        )
                        # Enqueue highest-yield read-only in-group searches ('wa' and 'shm') for pure property agent listings.
                        for q_term, prio_boost in (("wa", 4), ("shm", 3)):
                            search_url = f"{canon_url.rstrip('/')}/search/?q={q_term}"
                            s_canon_id, s_canon_url = extract_canonical_source_id("facebook", search_url)
                            outbox_events.append(
                                {
                                    "event_key": f"disc:{s_canon_id}:{window_key}",
                                    "event_type": "DISCOVER_SOURCE",
                                    "payload": {
                                        "platform": "facebook",
                                        "canonical_source_id": s_canon_id,
                                        "canonical_url": s_canon_url,
                                        "source_type": "facebook_group_search",
                                        "job_type": "fb_group_search",
                                        "title": f"{grp.get('title', '')} [cari: {q_term}]",
                                        "region": source.get("region", ""),
                                        "discovery_depth": next_depth,
                                        "parent_source_id": source["source_id"],
                                        "discovery_reason": f"ingroup_{q_term}_search:{canon_id}",
                                        "window_key": window_key,
                                        "adapter_version": FB_ADAPTER_VERSION,
                                        "priority": (26 if is_agent_grp else 22) + prio_boost,
                                    },
                                }
                            )
                        new_sources_queued += 1
                        discovered_in_step += 1

                if (is_group_search_job and discovered_in_step == 0) or (not is_group_search_job and new_in_step == 0):
                    consecutive_empty_steps += 1
                    if consecutive_empty_steps >= 4:
                        break
                else:
                    consecutive_empty_steps = 0

                if step + 1 < effective_scrolls:
                    await gentle_scroll(
                        page,
                        self.cfg.pipeline.scroll_delay_min_sec,
                        self.cfg.pipeline.scroll_delay_max_sec,
                    )

            final_cp = {
                "last_step": step + 1 if effective_scrolls > 0 else 0,
                "posts_processed": posts_processed,
                "contacts_extracted": contacts_extracted,
                "discovered_sources": new_sources_queued,
                "seen_hashes": list(seen_hashes)[-400:],
            }
            return "succeeded", final_cp, outbox_events, ""
        finally:
            broker.release_work_tab(res_id)

    async def _run_agency_web_job(
        self,
        job: dict[str, Any],
        source: dict[str, Any],
    ) -> tuple[str, dict[str, Any], list[dict[str, Any]], str]:
        url = source["canonical_url"]
        snap = await fetch_agency_directory_posts(url)
        posts_processed = 0
        contacts_extracted = 0

        for msg in snap.get("messages") or []:
            blob_meta = self.evidence.write_json_blob(
                {
                    "platform": "agency_web",
                    "source_url": url,
                    "post_url": msg.get("post_url", ""),
                    "author": msg.get("author", ""),
                    "text": msg.get("text", ""),
                    "captured_at": utc_iso(),
                    "adapter_version": AGENCY_ADAPTER_VERSION,
                }
            )
            blob_id = self.db.register_evidence_blob(blob_meta)
            res = self.resolver.ingest_extracted_post(
                platform="agency_web",
                source_id=source["source_id"],
                job_id=job["job_id"],
                post_url=msg.get("post_url") or url,
                author_platform_id=msg.get("author_platform_id") or "",
                author_name=msg.get("author") or "",
                profile_url=msg.get("profile_url") or msg.get("post_url") or url,
                declared_listing_count=msg.get("declared_listing_count"),
                text=msg.get("text") or "",
                links=msg.get("links") or [],
                published_at_raw="",
                discovery_city=source.get("region") or "",
                blob_id=blob_id,
                adapter_version=AGENCY_ADAPTER_VERSION,
            )
            posts_processed += 1
            contacts_extracted += int(res.get("contacts_found") or 0)

        return (
            "succeeded",
            {"posts_processed": posts_processed, "contacts_extracted": contacts_extracted},
            [],
            "",
        )

    async def run_async(
        self,
        *,
        max_jobs: int | None = None,
        max_scrolls: int | None = None,
        allow_stale_index: bool = False,
        platforms: list[str] | None = None,
        continuous: bool = False,
        idle_sleep_seconds: int = 120,
    ) -> tuple[int, dict[str, Any]]:
        """Run 1 scraping agent over queued jobs (single batch or continuous loop with safety stops)."""
        reclaimed = self.db.reclaim_expired_leases()
        if reclaimed:
            logger.info("Reclaimed %d expired lease(s) before starting.", reclaimed)
        self.dispatch_pending_outbox()

        limit_jobs = None if continuous else (max_jobs if max_jobs is not None else self.cfg.pipeline.max_jobs_per_run)
        scroll_limit = max_scrolls if max_scrolls is not None else self.cfg.pipeline.max_scrolls_per_source

        broker: BrowserBroker | None = None
        summary = {
            "worker_id": self.worker_id,
            "continuous": continuous,
            "reclaimed_leases": reclaimed,
            "jobs_attempted": 0,
            "jobs_succeeded": 0,
            "jobs_paused": 0,
            "jobs_failed": 0,
            "outbox_dispatched": 0,
            "cities_auto_seeded": 0,
            "stop_reason": "",
        }
        exit_code = EXIT_OK
        seeded_city_idx = 0

        try:
            while limit_jobs is None or summary["jobs_attempted"] < limit_jobs:
                stopped, stop_reason = self._stop_requested()
                if stopped:
                    summary["stop_reason"] = stop_reason
                    break

                if self.account_index and not allow_stale_index:
                    fresh, detail = self.account_index.is_fresh(for_handoff=False)
                    if not fresh:
                        summary["stop_reason"] = detail
                        exit_code = EXIT_PAUSED_OR_STALE
                        break

                self.db.reclaim_expired_leases()
                self.dispatch_pending_outbox()

                job = self.db.claim_next_job(
                    self.worker_id,
                    lease_seconds=self.cfg.pipeline.lease_seconds,
                    platforms=platforms,
                )
                if not job:
                    if not continuous:
                        break
                    # Only auto-seed Facebook cities when Facebook platform is included.
                    if platforms and "facebook" not in platforms:
                        logger.info("Queue drained for platforms=%s; stopping cleanly.", platforms)
                        break
                    # Auto-seed next city from config.discovery.cities when queue is empty.
                    cities = self.cfg.discovery.cities
                    seeded_any = False
                    while seeded_city_idx < len(cities):
                        city = cities[seeded_city_idx]
                        seeded_city_idx += 1
                        res = seed_facebook_city_queries(
                            self.db, [city], max_attempts=self.cfg.pipeline.max_job_attempts
                        )
                        if res["new_jobs_created"] > 0:
                            summary["cities_auto_seeded"] += 1
                            logger.info("Auto-seeded city '%s' (%d new jobs).", city, res["new_jobs_created"])
                            seeded_any = True
                            break
                    if seeded_any:
                        continue
                    # Reset city cursor for a new UTC day window after idling.
                    logger.info("Queue drained across all configured cities; sleeping %ds before re-checking.", idle_sleep_seconds)
                    for _ in range(max(1, idle_sleep_seconds // 5)):
                        stopped, stop_reason = self._stop_requested()
                        if stopped:
                            summary["stop_reason"] = stop_reason
                            break
                        await asyncio.sleep(5)
                    if summary["stop_reason"]:
                        break
                    seeded_city_idx = 0
                    continue

                summary["jobs_attempted"] += 1
                source = self.db.get_source(job["source_id"]) if job.get("source_id") else None
                if not source or source.get("policy_status") != "approved":
                    self.db.fail_or_pause_job(
                        job_id=job["job_id"],
                        worker_id=self.worker_id,
                        lease_generation=int(job["lease_generation"]),
                        new_status="paused_access",
                        error_class="policy_unapproved",
                        error_detail="Source policy is not approved.",
                    )
                    summary["jobs_paused"] += 1
                    continue

                try:
                    if source["platform"] == "facebook":
                        if broker is None:
                            broker = BrowserBroker(self.db, self.cfg.browser)
                            await broker.start()
                        outcome, cp, outbox, err_msg = await self._run_facebook_job(
                            broker, job, source, scroll_limit
                        )
                    elif source["platform"] == "agency_web":
                        outcome, cp, outbox, err_msg = await self._run_agency_web_job(job, source)
                    else:
                        outcome, cp, outbox, err_msg = (
                            "failed_terminal",
                            {},
                            [],
                            f"Unsupported platform: {source['platform']}",
                        )

                    if outcome == "succeeded":
                        self.db.complete_job(
                            job_id=job["job_id"],
                            worker_id=self.worker_id,
                            lease_generation=int(job["lease_generation"]),
                            checkpoint=cp,
                            outbox_events=outbox,
                        )
                        self.db.set_source_health(source["source_id"], "healthy")
                        summary["jobs_succeeded"] += 1
                        summary["outbox_dispatched"] += self.dispatch_pending_outbox()
                    elif outcome in {"paused_auth", "paused_access", "paused_quality"}:
                        self.db.fail_or_pause_job(
                            job_id=job["job_id"],
                            worker_id=self.worker_id,
                            lease_generation=int(job["lease_generation"]),
                            new_status=outcome,
                            error_class=outcome,
                            error_detail=err_msg,
                            checkpoint=cp,
                        )
                        summary["jobs_paused"] += 1
                        summary["stop_reason"] = f"{outcome}: {err_msg}"
                        if outcome == "paused_auth":
                            exit_code = EXIT_LOGIN_REQUIRED
                            break
                        if outcome == "paused_access":
                            exit_code = EXIT_CHECKPOINT
                            break
                    else:
                        self.db.fail_or_pause_job(
                            job_id=job["job_id"],
                            worker_id=self.worker_id,
                            lease_generation=int(job["lease_generation"]),
                            new_status=outcome,
                            error_class=outcome,
                            error_detail=err_msg,
                            checkpoint=cp,
                        )
                        summary["jobs_failed"] += 1
                except BrowserInterruptedError as exc:
                    self.db.fail_or_pause_job(
                        job_id=job["job_id"],
                        worker_id=self.worker_id,
                        lease_generation=int(job["lease_generation"]),
                        new_status="paused_access",
                        error_class="browser_interrupted",
                        error_detail=str(exc),
                    )
                    summary["jobs_paused"] += 1
                    summary["stop_reason"] = str(exc)
                    exit_code = EXIT_PAUSED_OR_STALE
                    break
                except DiskSpaceError as exc:
                    self.db.fail_or_pause_job(
                        job_id=job["job_id"],
                        worker_id=self.worker_id,
                        lease_generation=int(job["lease_generation"]),
                        new_status="paused_access",
                        error_class="disk_full",
                        error_detail=str(exc),
                    )
                    summary["stop_reason"] = str(exc)
                    exit_code = EXIT_ERROR
                    break
                except StaleLeaseError as exc:
                    logger.warning("Stale lease detected: %s", exc)
                    summary["jobs_failed"] += 1
                except Exception as exc:
                    logger.warning("Transient job failure on %s: %s", job["job_id"], exc)
                    self.db.fail_or_pause_job(
                        job_id=job["job_id"],
                        worker_id=self.worker_id,
                        lease_generation=int(job["lease_generation"]),
                        new_status="retry_wait",
                        error_class=type(exc).__name__,
                        error_detail=str(exc),
                        retry_delay_seconds=30 * int(job["attempt_count"]),
                    )
                    summary["jobs_failed"] += 1

                if limit_jobs is None or summary["jobs_attempted"] < limit_jobs:
                    if source["platform"] == "facebook":
                        pause = random.uniform(
                            self.cfg.pipeline.source_delay_min_sec,
                            self.cfg.pipeline.source_delay_max_sec,
                        )
                        if continuous and summary["jobs_attempted"] % 15 == 0:
                            pause += random.uniform(25.0, 45.0)
                            logger.info("Periodic session cooldown (%.1fs) after %d jobs.", pause, summary["jobs_attempted"])
                        await asyncio.sleep(pause)
                    elif source["platform"] == "agency_web":
                        await asyncio.sleep(random.uniform(0.25, 0.55))
        finally:
            if broker is not None:
                await broker.stop()

        return exit_code, {
            "status": "completed" if exit_code == EXIT_OK else "stopped",
            "exit_code": exit_code,
            "summary": summary,
            "metrics": self.db.get_metrics_snapshot(),
        }


def seed_facebook_city_queries(db: CollectorDB, cities: list[str], max_attempts: int = 3) -> dict[str, Any]:
    """Seed initial bounded Facebook search queries for specified Indonesian cities."""
    window_key = utc_iso()[:10]
    created_jobs = 0
    total_queries = 0

    for city in cities:
        clean_city = city.strip()
        if not clean_city:
            continue
        queries = [
            (f"agen properti {clean_city} wa", "posts", 24),
            (f"broker properti {clean_city} wa", "posts", 23),
            (f"jual rumah {clean_city} wa", "posts", 22),
            (f"jual beli properti {clean_city}", "groups", 21),
            (f"agen properti {clean_city}", "groups", 21),
            (f"property consultant {clean_city} whatsapp", "posts", 20),
            (f"marketing properti {clean_city} wa", "posts", 19),
        ]
        for q, kind, prio in queries:
            total_queries += 1
            url = f"https://www.facebook.com/search/{kind}/?q={quote(q)}"
            canon_id, canon_url = extract_canonical_source_id("facebook", url)
            src = db.upsert_source(
                platform="facebook",
                canonical_source_id=canon_id,
                canonical_url=canon_url,
                source_type=f"facebook_{kind}_search",
                title=f"FB {kind} search: {q}",
                region=clean_city,
                discovery_depth=0,
                discovery_reason="operator_city_seed",
            )
            _, created = db.enqueue_job(
                source_id=src["source_id"],
                platform="facebook",
                canonical_source_id=canon_id,
                job_type=f"fb_{kind}_search",
                window_key=window_key,
                adapter_version=FB_ADAPTER_VERSION,
                priority=prio,
                max_attempts=max_attempts,
            )
            if created:
                created_jobs += 1

    return {"cities": cities, "total_queries": total_queries, "new_jobs_created": created_jobs}
