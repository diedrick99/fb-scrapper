from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path
from typing import Any

from r123_collector.account_index import AccountIndexError, AccountIndexService
from r123_collector.adapters.agency_web import ADAPTER_VERSION as AGENCY_ADAPTER_VERSION
from r123_collector.adapters.facebook import ADAPTER_VERSION as FB_ADAPTER_VERSION
from r123_collector.browser_broker import BrowserBroker, interactive_login_async
from r123_collector.config import AppConfig, load_config
from r123_collector.db import CollectorDB, utc_iso
from r123_collector.evidence import EvidenceStore
from r123_collector.exporter import HandoffExporter
from r123_collector.normalizer import build_profile_url, extract_canonical_source_id, normalize_contact_phone
from r123_collector.resolver import EntityResolver
from r123_collector.worker import (
    EXIT_CHECKPOINT,
    EXIT_ERROR,
    EXIT_LOGIN_REQUIRED,
    EXIT_OK,
    SingleAgentOrchestrator,
    seed_facebook_city_queries,
)


def _setup_logging(verbose: bool = False) -> None:
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


def _emit(payload: dict[str, Any], as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    else:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def _load_index_if_configured(db: CollectorDB, cfg: AppConfig) -> tuple[AccountIndexService | None, str]:
    if not cfg.account_index.sha256_path:
        return None, "Account index path not configured."
    svc = AccountIndexService(db, cfg.account_index)
    try:
        svc.load_from_files()
        _, detail = svc.is_fresh(for_handoff=False)
        return svc, detail
    except AccountIndexError as exc:
        return svc, str(exc)


async def _run_health_async(db: CollectorDB, cfg: AppConfig, check_browser: bool) -> tuple[int, dict[str, Any]]:
    idx_svc, idx_detail = _load_index_if_configured(db, cfg)
    idx_fresh, _ = idx_svc.is_fresh(for_handoff=False) if idx_svc else (False, idx_detail)
    result: dict[str, Any] = {
        "db_path": cfg.paths.db_path,
        "browser_mode": cfg.browser.mode,
        "account_index": {"fresh": idx_fresh, "detail": idx_detail},
        "metrics": db.get_metrics_snapshot(),
    }
    if not check_browser:
        return EXIT_OK, result

    broker = BrowserBroker(db, cfg.browser, broker_id="healthcheck")
    await broker.start()
    try:
        await broker.page.goto("https://www.facebook.com", wait_until="domcontentloaded", timeout=cfg.browser.page_timeout_ms)
        await broker.page.wait_for_timeout(1800)
        health = await broker.check_facebook_health()
        result["facebook_session"] = {"status": health.status, "detail": health.detail}
        if health.status == "LOGIN_REQUIRED":
            return EXIT_LOGIN_REQUIRED, result
        if health.status == "CHECKPOINT_OR_CHALLENGE":
            return EXIT_CHECKPOINT, result
        return EXIT_OK, result
    finally:
        await broker.stop()


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", default=argparse.SUPPRESS, help="Path to YAML configuration.")
    common.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS, help="Emit JSON output to stdout.")
    common.add_argument("--verbose", action="store_true", default=argparse.SUPPRESS, help="Enable debug logs on stderr.")

    parser = argparse.ArgumentParser(
        prog="r123-collect",
        description="R123 1-agent property prospect collector implementing PLAN.md v1.0.",
    )
    parser.add_argument("--config", default="config/config.yaml", help="Path to YAML configuration.")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output to stdout.")
    parser.add_argument("--verbose", action="store_true", help="Enable debug logs on stderr.")

    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("login", parents=[common], help="Interactive 1-time Facebook login on dedicated persistent Chrome profile.")

    p_health = sub.add_parser("health", parents=[common], help="Check DB, R123 index freshness, and optional browser session health.")
    p_health.add_argument("--no-browser", action="store_true", help="Skip launching browser session check.")
    p_health.add_argument("--cdp-url", default="", help="Override Chrome CDP debug endpoint.")

    p_idx = sub.add_parser("index", parents=[common], help="Load and validate local SHA-256 R123/LBHub exclusion index.")
    p_idx.add_argument("--sha256", default="", help="Path to SHA-256 fingerprint or phone list file.")
    p_idx.add_argument("--meta", default="", help="Optional manifest JSON path.")

    p_seed = sub.add_parser("seed", parents=[common], help="Enqueue bounded Facebook search queries for specified Indonesian cities.")
    p_seed.add_argument("--city", action="append", required=True, help="City name (repeatable).")

    p_enq = sub.add_parser("enqueue", parents=[common], help="Enqueue a specific Facebook Group/Profile or public Agency URL.")
    p_enq.add_argument("--url", action="append", required=True, help="Target URL (repeatable).")
    p_enq.add_argument("--platform", choices=["facebook", "agency_web"], default="facebook")
    p_enq.add_argument("--region", default="Custom", help="Discovery region label.")
    p_enq.add_argument("--priority", type=int, default=25)

    p_run = sub.add_parser("run", parents=[common], help="Spin up 1 scraping agent to process queued jobs with leases & checkpoints.")
    p_run.add_argument("--max-jobs", type=int, default=None)
    p_run.add_argument("--max-scrolls", type=int, default=None)
    p_run.add_argument("--continuous", action="store_true", help="Run continuously across queued jobs and auto-seed cities until paused/stopped.")
    p_run.add_argument("--idle-sleep", type=int, default=120, help="Seconds to sleep when queue is drained in continuous mode.")
    p_run.add_argument("--cdp-url", default="", help="Attach to open Chrome debug endpoint (e.g. http://127.0.0.1:9222).")
    p_run.add_argument("--headless", action="store_true", help="Run persistent profile headless.")
    p_run.add_argument("--platform", action="append", choices=["facebook", "agency_web"], default=None)
    p_run.add_argument("--worker-id", default="", help="Override worker_id (e.g. agency-web-01 for parallel web worker).")
    p_run.add_argument("--allow-stale-index", action="store_true", help="Allow collection even if R123 index is stale/missing.")

    sub.add_parser("status", parents=[common], help="Show funnel metrics, queue counts, shared contacts, and index age.")

    p_cmp = sub.add_parser("compare", parents=[common], help="Compare all unique scraped phones against the R123 SHA-256 index.")
    p_cmp.add_argument(
        "--bucket",
        default="all",
        choices=["all", "not_in_r123_ready", "not_in_r123_review", "known_in_r123", "shared_business_contact"],
    )
    p_cmp.add_argument("--limit", type=int, default=200)

    p_rev = sub.add_parser("review", parents=[common], help="List or decide human review tasks.")
    rev_sub = p_rev.add_subparsers(dest="review_cmd", required=True)
    rev_sub.add_parser("list", parents=[common], help="List pending human review tasks.")
    p_dec = rev_sub.add_parser("decide", parents=[common], help="Apply a reversible review decision.")
    p_dec.add_argument("review_id")
    p_dec.add_argument("--decision", required=True, choices=["approve", "reject", "needs_evidence", "mark_shared_contact", "merge_entity"])
    p_dec.add_argument("--reviewer", required=True)
    p_dec.add_argument("--note", default="")
    p_dec.add_argument("--merge-target", default=None)

    p_sup = sub.add_parser("suppress", parents=[common], help="Add a phone or entity to DNC/suppression list.")
    p_sup.add_argument("--phone", default="")
    p_sup.add_argument("--entity-id", default="")
    p_sup.add_argument("--reason", required=True)

    p_exp = sub.add_parser("export", parents=[common], help="Run pre-handoff checks and export formula-safe CSV/JSONL + manifest.")
    p_exp.add_argument("--campaign", default="r123_new_agent_acq")
    p_exp.add_argument("--policy-period", default=None)
    p_exp.add_argument("--allow-stale-preview", action="store_true", help="Allow preview export if index is >24h or missing.")
    p_exp.add_argument("--webhook-url", default=None, help="Optional downstream AI Call/Chatbot webhook URL.")
    p_exp.add_argument("--webhook-secret", default=None)

    sub.add_parser("reclassify", parents=[common], help="Re-evaluate stored entities against current classifier & multi-offer rules.")

    p_pause = sub.add_parser("pause", parents=[common], help="Globally pause agent execution cleanly.")
    p_pause.add_argument("--reason", default="operator_requested")
    sub.add_parser("resume", parents=[common], help="Lift global pause and remove STOP file if present.")

    return parser


def main(argv: list[str] | None = None) -> int:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())

    parser = build_parser()
    args = parser.parse_args(argv)
    _setup_logging(args.verbose)

    cfg = load_config(args.config)
    db = CollectorDB(cfg.paths.db_path)
    evidence = EvidenceStore(cfg.paths.evidence_dir)

    if args.command == "login":
        health = asyncio.run(interactive_login_async(db, cfg.browser))
        code = EXIT_OK if health.status == "OK" else (EXIT_LOGIN_REQUIRED if health.status == "LOGIN_REQUIRED" else EXIT_CHECKPOINT)
        _emit({"status": health.status, "detail": health.detail, "profile_dir": cfg.browser.profile_dir}, args.as_json)
        return code

    if args.command == "health":
        if args.cdp_url:
            cfg.browser.mode = "cdp"
            cfg.browser.cdp_url = args.cdp_url
        code, payload = asyncio.run(_run_health_async(db, cfg, check_browser=not args.no_browser))
        _emit(payload, args.as_json)
        return code

    if args.command == "index":
        svc = AccountIndexService(db, cfg.account_index)
        try:
            ver = svc.load_from_files(
                sha256_path=args.sha256 or None,
                meta_path=args.meta or None,
            )
            fresh, detail = svc.is_fresh(for_handoff=False)
            _emit({"loaded": True, "fresh": fresh, "detail": detail, "version": ver}, args.as_json)
            return EXIT_OK
        except AccountIndexError as exc:
            _emit({"loaded": False, "error": str(exc)}, args.as_json)
            return EXIT_ERROR

    if args.command == "seed":
        res = seed_facebook_city_queries(db, args.city, max_attempts=cfg.pipeline.max_job_attempts)
        _emit(res, args.as_json)
        return EXIT_OK

    if args.command == "enqueue":
        window_key = utc_iso()[:10]
        added = []
        for raw_url in args.url:
            canon_id, canon_url = extract_canonical_source_id(args.platform, raw_url)
            adapter_ver = FB_ADAPTER_VERSION if args.platform == "facebook" else AGENCY_ADAPTER_VERSION
            job_type = "fb_group_feed" if args.platform == "facebook" else "agency_web_directory"
            src = db.upsert_source(
                platform=args.platform,
                canonical_source_id=canon_id,
                canonical_url=canon_url,
                source_type=job_type,
                title=canon_id,
                region=args.region,
                discovery_depth=0,
                discovery_reason="operator_enqueue",
            )
            job, created = db.enqueue_job(
                source_id=src["source_id"],
                platform=args.platform,
                canonical_source_id=canon_id,
                job_type=job_type,
                window_key=window_key,
                adapter_version=adapter_ver,
                priority=args.priority,
                max_attempts=cfg.pipeline.max_job_attempts,
            )
            added.append({"job_id": job["job_id"], "created": created, "canonical_url": canon_url})
        _emit({"enqueued": added}, args.as_json)
        return EXIT_OK

    if args.command == "run":
        if args.cdp_url:
            cfg.browser.mode = "cdp"
            cfg.browser.cdp_url = args.cdp_url
        if args.headless:
            cfg.browser.headless = True
        if args.worker_id:
            cfg.pipeline.worker_id = args.worker_id
        idx_svc, _ = _load_index_if_configured(db, cfg)
        orch = SingleAgentOrchestrator(cfg, db, evidence, account_index=idx_svc)
        code, payload = asyncio.run(
            orch.run_async(
                max_jobs=args.max_jobs,
                max_scrolls=args.max_scrolls,
                allow_stale_index=args.allow_stale_index,
                platforms=args.platform,
                continuous=args.continuous,
                idle_sleep_seconds=args.idle_sleep,
            )
        )
        _emit(payload, args.as_json)
        return code

    if args.command == "status":
        _emit(db.get_metrics_snapshot(), args.as_json)
        return EXIT_OK

    if args.command == "compare":
        with db.connect() as conn:
            active_idx = conn.execute(
                "SELECT version_id, source_name, checked_at, distinct_hashes, scope_label FROM account_index_version WHERE is_active = 1 LIMIT 1"
            ).fetchone()
            rows = conn.execute(
                """
                SELECT cp.canonical_value, cp.contact_type, cp.is_shared_contact,
                       GROUP_CONCAT(DISTINCT NULLIF(e.display_name, '')) AS entity_names,
                       GROUP_CONCAT(DISTINCT e.role_class) AS roles,
                       GROUP_CONCAT(DISTINCT e.identity_quality) AS qualities,
                       (SELECT ea.alias_value FROM entity_contact_claim ecc2 JOIN entity_alias ea ON ea.entity_id = ecc2.entity_id WHERE ecc2.contact_id = cp.contact_id AND ea.alias_type = 'profile_url' LIMIT 1) AS profile_url_stored,
                       (SELECT ea.alias_value FROM entity_contact_claim ecc3 JOIN entity_alias ea ON ea.entity_id = ecc3.entity_id WHERE ecc3.contact_id = cp.contact_id AND ea.alias_type = 'facebook_author_id' LIMIT 1) AS fb_author_id,
                       (SELECT COUNT(DISTINCT lo.offer_id) FROM entity_contact_claim ecc4 JOIN listing_offer lo ON lo.entity_id = ecc4.entity_id WHERE ecc4.contact_id = cp.contact_id) AS unique_offers,
                       MAX(e.declared_listing_count) AS declared_listing_count,
                       (SELECT COUNT(DISTINCT po.source_post_id) FROM entity_contact_claim ecc5 JOIN post_observation po ON po.observation_id = ecc5.evidence_observation_id WHERE ecc5.contact_id = cp.contact_id) AS observed_posts,
                       (SELECT am.match_status FROM account_match am WHERE am.contact_id = cp.contact_id ORDER BY am.checked_at DESC, am.rowid DESC LIMIT 1) AS r123_match_status
                FROM contact_point cp
                LEFT JOIN entity_contact_claim ecc ON ecc.contact_id = cp.contact_id AND ecc.status != 'revoked'
                LEFT JOIN entity e ON e.entity_id = ecc.entity_id
                WHERE cp.contact_type IN ('mobile_id', 'landline_id')
                GROUP BY cp.contact_id
                ORDER BY cp.created_at DESC
                """
            ).fetchall()

        summary = {
            "total_unique_phones": 0,
            "not_in_r123_ready": 0,
            "not_in_r123_review": 0,
            "known_in_r123": 0,
            "shared_business_contact": 0,
            "rejected_or_other": 0,
        }
        items = []
        for r in rows:
            ms = r["r123_match_status"] or "lookup_unavailable"
            roles = [x for x in (r["roles"] or "").split(",") if x]
            quals = [x for x in (r["qualities"] or "").split(",") if x]
            if (roles and all(rl in {"vendor", "direct_owner"} for rl in roles)) or (quals and all(q == "rejected" for q in quals)):
                cat = "rejected_or_other"
            elif ms in {"known_individual_account", "known_inactive_account"}:
                cat = "known_in_r123"
            elif bool(r["is_shared_contact"]) or ms == "shared_business_contact":
                cat = "shared_business_contact"
            elif ms in {"no_match_in_lbhub", "no_match_in_authoritative_scope"} and "agent" in roles and "verified" in quals:
                cat = "not_in_r123_ready"
            elif ms in {"no_match_in_lbhub", "no_match_in_authoritative_scope", "ambiguous_identity"}:
                cat = "not_in_r123_review"
            else:
                cat = "rejected_or_other"

            summary["total_unique_phones"] += 1
            summary[cat] += 1
            if args.bucket == "all" or args.bucket == cat:
                prof = r["profile_url_stored"] or build_profile_url("facebook", r["fb_author_id"] or "")
                items.append(
                    {
                        "phone_canonical": r["canonical_value"],
                        "bucket": cat,
                        "r123_match_status": ms,
                        "entity_names": r["entity_names"] or "",
                        "profile_url": prof,
                        "unique_offers": r["unique_offers"] or 0,
                        "declared_listing_count": r["declared_listing_count"],
                        "observed_posts": r["observed_posts"] or 0,
                        "roles": roles,
                    }
                )

        _emit(
            {
                "active_account_index": dict(active_idx) if active_idx else None,
                "summary": summary,
                "count": len(items[: args.limit]),
                "items": items[: args.limit],
            },
            args.as_json,
        )
        return EXIT_OK

    if args.command == "review":
        if args.review_cmd == "list":
            with db.connect() as conn:
                rows = [
                    dict(r)
                    for r in conn.execute(
                        """
                        SELECT rt.*, e.display_name, e.role_class, e.identity_quality
                        FROM review_task rt
                        JOIN entity e ON e.entity_id = rt.entity_id
                        WHERE rt.status = 'pending'
                        ORDER BY rt.created_at ASC
                        LIMIT 50
                        """
                    ).fetchall()
                ]
            _emit({"pending_count": len(rows), "reviews": rows}, args.as_json)
            return EXIT_OK
        if args.review_cmd == "decide":
            resolver = EntityResolver(db)
            res = resolver.apply_review_decision(
                review_id=args.review_id,
                decision=args.decision,
                reviewer=args.reviewer,
                note=args.note,
                merge_target_entity_id=args.merge_target,
            )
            _emit(res, args.as_json)
            return EXIT_OK

    if args.command == "suppress":
        canon_phone = None
        if args.phone:
            norm = normalize_contact_phone(args.phone)
            if not norm:
                _emit({"error": f"Invalid Indonesian phone number: {args.phone}"}, args.as_json)
                return EXIT_ERROR
            canon_phone = norm[1]
        sup_id = db.add_suppression(
            contact_canonical=canon_phone,
            entity_id=args.entity_id or None,
            reason=args.reason,
        )
        _emit({"suppression_id": sup_id, "contact_canonical": canon_phone, "entity_id": args.entity_id or None}, args.as_json)
        return EXIT_OK

    if args.command == "export":
        idx_svc, _ = _load_index_if_configured(db, cfg)
        exporter = HandoffExporter(cfg, db, account_index=idx_svc)
        try:
            res = exporter.export_batch(
                campaign=args.campaign,
                policy_period=args.policy_period,
                allow_stale_preview=args.allow_stale_preview,
                webhook_url=args.webhook_url,
                webhook_secret=args.webhook_secret,
            )
            _emit(res, args.as_json)
            return EXIT_OK
        except RuntimeError as exc:
            _emit({"error": str(exc)}, args.as_json)
            return EXIT_ERROR

    if args.command == "reclassify":
        idx_svc, _ = _load_index_if_configured(db, cfg)
        resolver = EntityResolver(db, account_index=idx_svc)
        res = resolver.reclassify_all_entities()
        _emit(res, args.as_json)
        return EXIT_OK

    if args.command == "pause":
        db.set_global_pause(True, args.reason)
        _emit({"paused": True, "reason": args.reason}, args.as_json)
        return EXIT_OK

    if args.command == "resume":
        db.set_global_pause(False, "")
        stop_file = Path(cfg.paths.stop_file)
        if stop_file.exists():
            stop_file.unlink(missing_ok=True)
        _emit({"paused": False}, args.as_json)
        return EXIT_OK

    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
