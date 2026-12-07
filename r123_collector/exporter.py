from __future__ import annotations

import csv
import hashlib
import hmac
import io
import json
import os
import uuid
from pathlib import Path
from typing import Any

import httpx

from r123_collector.account_index import AccountIndexService
from r123_collector.config import AppConfig
from r123_collector.db import CollectorDB, utc_iso
from r123_collector.normalizer import build_profile_url, build_wa_url, canonicalize_url


READY_COLUMNS = [
    "prospect_id",
    "entity_type",
    "display_name",
    "profile_url",
    "sample_post_url",
    "business_phone",
    "whatsapp_url",
    "contact_type",
    "contact_ownership",
    "agency_name",
    "branch_name",
    "service_areas",
    "discovery_cities",
    "observed_posts",
    "unique_offers",
    "declared_listing_count",
    "estimated_property_clusters",
    "observed_active_days",
    "max_price_idr",
    "identity_quality",
    "r123_match_status",
    "r123_scope_caveat",
    "account_index_version",
    "r123_checked_at",
    "commercial_priority",
    "priority_reasons",
    "suggested_product_need",
    "calibration_status",
    "evidence_observation_ids",
]


def sanitize_csv_cell(value: Any) -> str:
    """Neutralize spreadsheet formula injection (=, +, -, @, tab, CR) per PLAN Section 14.4."""
    if value is None:
        return ""
    if isinstance(value, (list, dict)):
        text = "; ".join(str(x) for x in value) if isinstance(value, list) else json.dumps(value, ensure_ascii=False)
    else:
        text = str(value)
    if text and text[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + text
    return text


def write_safe_csv(path: Path, rows: list[dict[str, Any]], columns: list[str]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_ALL, lineterminator="\r\n")
    writer.writerow(columns)
    for row in rows:
        writer.writerow([sanitize_csv_cell(row.get(col, "")) for col in columns])
    raw = ("\ufeff" + buf.getvalue()).encode("utf-8")
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp.write_bytes(raw)
    os.replace(tmp, path)
    return hashlib.sha256(raw).hexdigest()


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(r, ensure_ascii=False, default=str) for r in rows]
    raw = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp.write_bytes(raw)
    os.replace(tmp, path)
    return hashlib.sha256(raw).hexdigest()


class HandoffExporter:
    """Controlled batch exporter enforcing freshness, suppression, re-match, and handoff idempotency."""

    def __init__(
        self,
        cfg: AppConfig,
        db: CollectorDB,
        account_index: AccountIndexService | None = None,
    ) -> None:
        self.cfg = cfg
        self.db = db
        self.account_index = account_index

    def export_batch(
        self,
        *,
        campaign: str = "r123_new_agent_acq",
        policy_period: str | None = None,
        allow_stale_preview: bool = False,
        webhook_url: str | None = None,
        webhook_secret: str | None = None,
    ) -> dict[str, Any]:
        period = policy_period or utc_iso()[:7]
        if self.account_index:
            fresh, detail = self.account_index.is_fresh(for_handoff=True)
            if not fresh and not allow_stale_preview:
                raise RuntimeError(f"Handoff blocked by freshness gate: {detail}")
        elif not allow_stale_preview:
            raise RuntimeError("Handoff blocked: no validated account index loaded.")

        now = utc_iso()
        batch_id = f"batch_{now[:10].replace('-', '')}_{uuid.uuid4().hex[:8]}"
        out_dir = Path(self.cfg.paths.export_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        ready_rows: list[dict[str, Any]] = []
        review_rows: list[dict[str, Any]] = []
        excluded_summary = {
            "known_account": 0,
            "suppressed": 0,
            "already_handed_off": 0,
            "rejected_role": 0,
        }

        with self.db.connect(immediate=True) as conn:
            suppressed_phones = {
                r["contact_canonical"]
                for r in conn.execute("SELECT contact_canonical FROM suppression WHERE contact_canonical IS NOT NULL").fetchall()
            }
            suppressed_entities = {
                r["entity_id"]
                for r in conn.execute("SELECT entity_id FROM suppression WHERE entity_id IS NOT NULL").fetchall()
            }
            prior_handoffs = {
                r["entity_id"]
                for r in conn.execute(
                    "SELECT entity_id FROM handoff_item WHERE campaign = ? AND policy_period = ?",
                    (campaign, period),
                ).fetchall()
            }

            entities = conn.execute(
                "SELECT * FROM entity WHERE merged_into_entity_id IS NULL ORDER BY updated_at DESC"
            ).fetchall()

            for ent in entities:
                eid = str(ent["entity_id"])
                if ent["identity_quality"] == "rejected" or ent["role_class"] in {"vendor", "direct_owner"}:
                    excluded_summary["rejected_role"] += 1
                    continue
                if eid in suppressed_entities:
                    excluded_summary["suppressed"] += 1
                    continue

                contacts = conn.execute(
                    """
                    SELECT cp.*, ecc.ownership_type, ecc.evidence_observation_id
                    FROM entity_contact_claim ecc
                    JOIN contact_point cp ON cp.contact_id = ecc.contact_id
                    WHERE ecc.entity_id = ? AND ecc.status != 'revoked'
                      AND cp.contact_type IN ('mobile_id', 'landline_id')
                    ORDER BY CASE WHEN cp.contact_type = 'mobile_id' THEN 0 ELSE 1 END, ecc.confidence DESC
                    """,
                    (eid,),
                ).fetchall()
                if not contacts:
                    continue

                primary = contacts[0]
                if any(c["canonical_value"] in suppressed_phones for c in contacts):
                    excluded_summary["suppressed"] += 1
                    continue

                any_shared = any(bool(c["is_shared_contact"]) for c in contacts)

                # Re-check against latest account index before handoff (PLAN Section 8.5).
                if self.account_index:
                    match = self.account_index.match_contact(
                        contact_canonical=primary["canonical_value"],
                        contact_sha256=primary["sha256_fingerprint"],
                        is_shared_contact=any_shared,
                        identity_quality=ent["identity_quality"],
                        for_handoff=not allow_stale_preview,
                    )
                else:
                    match = {
                        "match_status": "lookup_unavailable",
                        "index_version_id": None,
                        "scope_caveat": "Preview export without active account index.",
                    }

                if match["match_status"] in {"known_individual_account", "known_inactive_account"}:
                    excluded_summary["known_account"] += 1
                    continue

                agency_row = conn.execute(
                    """
                    SELECT a.network_name, a.branch_name
                    FROM entity_agency_claim eac
                    JOIN agency a ON a.agency_id = eac.agency_id
                    WHERE eac.entity_id = ?
                    LIMIT 1
                    """,
                    (eid,),
                ).fetchone()
                asm = conn.execute(
                    "SELECT * FROM commercial_assessment WHERE entity_id = ?",
                    (eid,),
                ).fetchone()
                obs_ids = [
                    r["evidence_observation_id"]
                    for r in conn.execute(
                        "SELECT DISTINCT evidence_observation_id FROM entity_contact_claim WHERE entity_id = ? AND evidence_observation_id IS NOT NULL",
                        (eid,),
                    ).fetchall()
                ]
                prof_row = conn.execute(
                    """
                    SELECT alias_type, alias_value FROM entity_alias
                    WHERE entity_id = ? AND alias_type IN ('profile_url', 'facebook_author_id', 'agency_web_author_id')
                    ORDER BY CASE alias_type WHEN 'profile_url' THEN 0 ELSE 1 END
                    LIMIT 1
                    """,
                    (eid,),
                ).fetchone()
                post_row = conn.execute(
                    """
                    SELECT sp.platform, sp.canonical_url, sp.author_platform_id
                    FROM entity_contact_claim ecc
                    JOIN post_observation po ON po.observation_id = ecc.evidence_observation_id
                    JOIN source_post sp ON sp.source_post_id = po.source_post_id
                    WHERE ecc.entity_id = ?
                    ORDER BY po.observed_at DESC
                    LIMIT 1
                    """,
                    (eid,),
                ).fetchone()
                profile_url = ""
                if prof_row:
                    if prof_row["alias_type"] == "profile_url":
                        profile_url = str(prof_row["alias_value"] or "")
                    elif prof_row["alias_type"] == "facebook_author_id":
                        profile_url = build_profile_url("facebook", str(prof_row["alias_value"] or ""))
                if not profile_url and post_row:
                    profile_url = build_profile_url(
                        str(post_row["platform"] or "facebook"),
                        str(post_row["author_platform_id"] or ""),
                        str(post_row["canonical_url"] or ""),
                    )
                sample_post_url = ""
                if post_row and post_row["canonical_url"]:
                    try:
                        sample_post_url = canonicalize_url(str(post_row["canonical_url"]))
                    except ValueError:
                        sample_post_url = str(post_row["canonical_url"])

                record = {
                    "prospect_id": eid,
                    "entity_type": ent["entity_type"],
                    "display_name": ent["display_name"],
                    "profile_url": profile_url,
                    "sample_post_url": sample_post_url,
                    "business_phone": primary["canonical_value"],
                    "whatsapp_url": build_wa_url(primary["contact_type"], primary["canonical_value"]),
                    "contact_type": primary["contact_type"],
                    "contact_ownership": "office" if any_shared else primary["ownership_type"],
                    "agency_name": agency_row["network_name"] if agency_row else "",
                    "branch_name": agency_row["branch_name"] if agency_row else "",
                    "service_areas": json.loads(ent["service_areas_json"] or "[]"),
                    "discovery_cities": json.loads(ent["discovery_cities_json"] or "[]"),
                    "observed_posts": asm["observed_posts"] if asm else 0,
                    "unique_offers": asm["unique_offers"] if asm else 0,
                    "declared_listing_count": ent["declared_listing_count"] if "declared_listing_count" in ent.keys() else None,
                    "estimated_property_clusters": asm["estimated_clusters"] if asm else 0,
                    "observed_active_days": asm["observed_active_days"] if asm else None,
                    "max_price_idr": asm["max_price_idr"] if asm else None,
                    "identity_quality": ent["identity_quality"],
                    "r123_match_status": match["match_status"],
                    "r123_scope_caveat": match["scope_caveat"],
                    "account_index_version": match["index_version_id"] or "",
                    "r123_checked_at": now,
                    "commercial_priority": asm["priority_tier"] if asm else "HOLD_REVIEW",
                    "priority_reasons": json.loads(asm["priority_reasons_json"] or "[]") if asm else [],
                    "suggested_product_need": asm["suggested_product_need"] if asm else "",
                    "calibration_status": asm["calibration_status"] if asm else "uncalibrated_rules",
                    "evidence_observation_ids": obs_ids,
                }

                is_ready = (
                    ent["role_class"] == "agent"
                    and ent["identity_quality"] == "verified"
                    and not any_shared
                    and match["match_status"] in {"no_match_in_lbhub", "no_match_in_authoritative_scope"}
                )

                if is_ready:
                    if eid in prior_handoffs:
                        excluded_summary["already_handed_off"] += 1
                        continue
                    ready_rows.append(record)
                else:
                    review_rows.append(record)

            ready_csv_path = out_dir / f"prospects-ready-{batch_id}.csv"
            ready_jsonl_path = out_dir / f"prospects-ready-{batch_id}.jsonl"
            review_csv_path = out_dir / f"needs-review-{batch_id}.csv"
            manifest_path = out_dir / f"batch-manifest-{batch_id}.json"

            ready_csv_sha = write_safe_csv(ready_csv_path, ready_rows, READY_COLUMNS)
            ready_jsonl_sha = write_jsonl(ready_jsonl_path, ready_rows)
            review_csv_sha = write_safe_csv(review_csv_path, review_rows, READY_COLUMNS)

            manifest = {
                "batch_id": batch_id,
                "campaign": campaign,
                "policy_period": period,
                "exported_at": now,
                "pipeline_version": self.cfg.pipeline.version,
                "account_index_version": self.account_index.active_version if self.account_index else None,
                "allow_stale_preview": allow_stale_preview,
                "counts": {
                    "ready_prospects": len(ready_rows),
                    "needs_review": len(review_rows),
                    "excluded": excluded_summary,
                },
                "files": {
                    "ready_csv": {"path": str(ready_csv_path), "sha256": ready_csv_sha},
                    "ready_jsonl": {"path": str(ready_jsonl_path), "sha256": ready_jsonl_sha},
                    "review_csv": {"path": str(review_csv_path), "sha256": review_csv_sha},
                },
                "scope_notice": (
                    "Status no_match_in_lbhub means no exact match against the loaded read-only SHA-256 index; "
                    "it is not proof that an agent has no account under another phone or email."
                ),
            }
            manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
            manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
            manifest_path.write_bytes(manifest_bytes)

            conn.execute(
                """
                INSERT INTO handoff_batch (
                    batch_id, campaign, index_version_id, pipeline_version,
                    ready_count, review_count, manifest_sha256, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    campaign,
                    self.account_index.active_version["version_id"]
                    if (self.account_index and self.account_index.active_version)
                    else None,
                    self.cfg.pipeline.version,
                    len(ready_rows),
                    len(review_rows),
                    manifest_sha,
                    now,
                ),
            )
            for row in ready_rows:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO handoff_item (
                        handoff_item_id, batch_id, entity_id, campaign, policy_period, status, created_at
                    ) VALUES (?, ?, ?, ?, ?, 'exported', ?)
                    """,
                    (
                        f"hnd_{uuid.uuid4().hex[:12]}",
                        batch_id,
                        row["prospect_id"],
                        campaign,
                        period,
                        now,
                    ),
                )

        webhook_result = None
        if webhook_url:
            webhook_result = _deliver_handoff_webhook(
                webhook_url=webhook_url,
                webhook_secret=webhook_secret,
                manifest=manifest,
                prospects=ready_rows,
            )

        self.db.log_audit(
            actor="exporter",
            action="export_handoff_batch",
            target_type="handoff_batch",
            target_id=batch_id,
            detail={"ready": len(ready_rows), "review": len(review_rows), "campaign": campaign},
        )
        return {
            "batch_id": batch_id,
            "manifest_path": str(manifest_path),
            "manifest": manifest,
            "webhook_delivery": webhook_result,
        }


def _deliver_handoff_webhook(
    *,
    webhook_url: str,
    webhook_secret: str | None,
    manifest: dict[str, Any],
    prospects: list[dict[str, Any]],
) -> dict[str, Any]:
    payload = {
        "event": "R123.HANDOFF.BATCH_EXPORTED",
        "batch_id": manifest["batch_id"],
        "campaign": manifest["campaign"],
        "count": len(prospects),
        "scope_notice": manifest["scope_notice"],
        "prospects": prospects,
    }
    raw = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "R123-Collector-Handoff/1.0",
        "X-R123-Batch-Id": manifest["batch_id"],
    }
    if webhook_secret:
        sig = hmac.new(webhook_secret.encode("utf-8"), raw, hashlib.sha256).hexdigest()
        headers["X-R123-Signature"] = f"sha256={sig}"

    try:
        with httpx.Client(timeout=20.0) as client:
            resp = client.post(webhook_url, content=raw, headers=headers)
        return {"success": 200 <= resp.status_code < 300, "status_code": resp.status_code}
    except Exception as exc:
        return {"success": False, "error": str(exc)}
