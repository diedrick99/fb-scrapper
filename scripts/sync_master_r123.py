"""Read-only sync & live cross-match against Rumah123 production master DB (brains on 43.157.210.9).

Strictly enforces PostgreSQL `SET default_transaction_read_only = on;` on every query.
Outputs:
  1. Refreshes local SHA-256 exclusion index + manifest JSON (atomic replace).
  2. Reloads the fresh index into collector.db via `r123-collect index`.
  3. Writes formula-safe CSV `output/master-r123-match-latest.csv` categorizing every unique
     scraped phone into: TRULY_NEW_VERIFIED_AGENT, TRULY_NEW_NEEDS_REVIEW,
     WINBACK_EXPIRED_R123_AGENT, ACTIVE_R123_SUBSCRIBER, HOMEOWNER_IN_R123,
     SHARED_NEW_CONTACT, or REJECTED_NOISE.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _load_dotenv_simple(env_path: Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_dotenv_simple(Path(r"C:\Users\diedr\fb-scrapper\.env"))
SSH_HOST = os.environ.get("R123_MASTER_SSH_HOST", "")
DEFAULT_DB = Path(r"C:\Users\diedr\fb-scrapper\data\collector.db")
DEFAULT_INDEX = Path(r"C:\Users\diedr\facebook-agent-research\known-phone-sha256.txt")
DEFAULT_META = Path(r"C:\Users\diedr\facebook-agent-research\known-phone-meta.json")
DEFAULT_OUT_CSV = Path(r"C:\Users\diedr\fb-scrapper\output\master-r123-match-latest.csv")


def sanitize_csv_cell(value: Any) -> str:
    if value is None:
        return ""
    s = str(value)
    if s and s[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + s
    return s


def _run_remote_psql_readonly(sql: str, timeout: int = 120) -> str:
    if not SSH_HOST:
        raise RuntimeError("R123_MASTER_SSH_HOST is not set in environment or .env.")
    full_sql = "SET default_transaction_read_only = on;\n" + sql
    proc = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", SSH_HOST, "sudo -n -u postgres psql -d brains -At -v ON_ERROR_STOP=1"],
        input=full_sql,
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Remote read-only psql failed (rc={proc.returncode}): {proc.stderr.strip()}")
    lines = [ln for ln in proc.stdout.splitlines() if ln.strip() and ln.strip() != "SET"]
    return "\n".join(lines)


def refresh_sha256_index(index_path: Path, meta_path: Path) -> dict[str, Any]:
    """Fetch distinct normalized production agent phone SHA-256 hashes (no raw PII stored in index)."""
    sql = r"""
    SELECT DISTINCT encode(
        digest(
            CASE
                WHEN regexp_replace(wa_phone, '\D', '', 'g') ~ '^0'
                    THEN '62' || substr(regexp_replace(wa_phone, '\D', '', 'g'), 2)
                ELSE regexp_replace(wa_phone, '\D', '', 'g')
            END,
            'sha256'
        ),
        'hex'
    )
    FROM agent_contact
    WHERE wa_phone IS NOT NULL
      AND trim(wa_phone) != ''
      AND COALESCE(source, '') NOT IN ('test_seed', 'waba_pilot_test')
    ORDER BY 1;
    """
    try:
        raw_out = _run_remote_psql_readonly(sql, timeout=180)
        hashes = [ln.strip().lower() for ln in raw_out.splitlines() if len(ln.strip()) == 64]
    except RuntimeError:
        # Fallback if pgcrypto digest() is unavailable: hash on remote python without printing raw phones over wire.
        py_cmd = (
            "sudo -n -u postgres psql -d brains -At -c "
            "\"SET default_transaction_read_only = on; "
            "SELECT DISTINCT CASE WHEN regexp_replace(wa_phone, '\\\\D', '', 'g') ~ '^0' "
            "THEN '62' || substr(regexp_replace(wa_phone, '\\\\D', '', 'g'), 2) "
            "ELSE regexp_replace(wa_phone, '\\\\D', '', 'g') END "
            "FROM agent_contact WHERE wa_phone IS NOT NULL AND trim(wa_phone) != '' "
            "AND COALESCE(source, '') NOT IN ('test_seed', 'waba_pilot_test');\" "
            "| python3 -c \"import hashlib, sys; "
            "hs = sorted({hashlib.sha256(l.strip().encode()).hexdigest() for l in sys.stdin if l.strip() and l.strip() != 'SET'}); "
            "print('\\n'.join(hs))\""
        )
        proc = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", SSH_HOST, py_cmd],
            text=True,
            encoding="utf-8",
            capture_output=True,
            timeout=180,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Fallback SHA-256 index sync failed: {proc.stderr.strip()}")
        hashes = [ln.strip().lower() for ln in proc.stdout.splitlines() if len(ln.strip()) == 64]

    if len(hashes) < 100_000:
        raise RuntimeError(f"Refusing to overwrite index: received only {len(hashes)} hashes.")

    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    index_bytes = ("\n".join(hashes) + "\n").encode("utf-8")
    tmp_idx = index_path.with_name(f".{index_path.name}.tmp.{os.getpid()}")
    tmp_idx.write_bytes(index_bytes)
    os.replace(tmp_idx, index_path)

    meta = {
        "distinct_hashes": len(hashes),
        "checked_at": now_iso,
        "source": "production brains.agent_contact",
        "excluded_sources": ["test_seed", "waba_pilot_test"],
        "sha256_file_checksum": hashlib.sha256(index_bytes).hexdigest(),
    }
    tmp_meta = meta_path.with_name(f".{meta_path.name}.tmp.{os.getpid()}")
    tmp_meta.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp_meta, meta_path)
    return meta


def cross_match_collector_vs_master(db_path: Path, out_csv: Path) -> dict[str, Any]:
    uri = f"file:{db_path.as_posix()}?mode=ro"
    db = sqlite3.connect(uri, uri=True, timeout=15)
    db.row_factory = sqlite3.Row
    rows = db.execute(
        """
        SELECT cp.contact_id, cp.canonical_value, cp.contact_type, cp.is_shared_contact, cp.created_at,
               GROUP_CONCAT(DISTINCT NULLIF(e.display_name, '')) AS entity_names,
               GROUP_CONCAT(DISTINCT e.role_class) AS roles,
               GROUP_CONCAT(DISTINCT e.identity_quality) AS qualities,
               (SELECT ea.alias_value FROM entity_contact_claim ecc2 JOIN entity_alias ea ON ea.entity_id = ecc2.entity_id WHERE ecc2.contact_id = cp.contact_id AND ea.alias_type = 'profile_url' LIMIT 1) AS profile_url,
               (SELECT sp.canonical_url FROM entity_contact_claim ecc3 JOIN post_observation po ON po.observation_id = ecc3.evidence_observation_id JOIN source_post sp ON sp.source_post_id = po.source_post_id WHERE ecc3.contact_id = cp.contact_id ORDER BY po.observed_at DESC LIMIT 1) AS sample_post_url,
               (SELECT COUNT(DISTINCT lo.offer_id) FROM entity_contact_claim ecc4 JOIN listing_offer lo ON lo.entity_id = ecc4.entity_id WHERE ecc4.contact_id = cp.contact_id) AS unique_offers,
               MAX(e.declared_listing_count) AS declared_listing_count,
               (SELECT COUNT(DISTINCT po2.source_post_id) FROM entity_contact_claim ecc5 JOIN post_observation po2 ON po2.observation_id = ecc5.evidence_observation_id WHERE ecc5.contact_id = cp.contact_id) AS observed_posts,
               (SELECT MAX(lo2.price_idr) FROM entity_contact_claim ecc6 JOIN listing_offer lo2 ON lo2.entity_id = ecc6.entity_id WHERE ecc6.contact_id = cp.contact_id) AS max_price_idr,
               (SELECT GROUP_CONCAT(DISTINCT a.network_name) FROM entity_contact_claim ecc7 JOIN entity_agency_claim eac ON eac.entity_id = ecc7.entity_id JOIN agency a ON a.agency_id = eac.agency_id WHERE ecc7.contact_id = cp.contact_id) AS agencies
        FROM contact_point cp
        LEFT JOIN entity_contact_claim ecc ON ecc.contact_id = cp.contact_id AND ecc.status != 'revoked'
        LEFT JOIN entity e ON e.entity_id = ecc.entity_id
        WHERE cp.contact_type IN ('mobile_id', 'landline_id')
        GROUP BY cp.contact_id
        ORDER BY cp.created_at DESC
        """
    ).fetchall()
    db.close()

    clean_phones = [r["canonical_value"] for r in rows if r["canonical_value"] and r["canonical_value"].isdigit()]
    by_phone: dict[str, dict[str, Any]] = {}

    # Batch in chunks of 1,500 phones to scale smoothly to 10,000+ rows.
    chunk_size = 1500
    for i in range(0, len(clean_phones), chunk_size):
        chunk = clean_phones[i : i + chunk_size]
        vals_sql = ",".join(f"('{p}')" for p in chunk)
        sql = f"""
        WITH input_phones(phone) AS (VALUES {vals_sql}),
        ac_norm AS (
            SELECT
                CASE
                    WHEN regexp_replace(wa_phone, '\\D', '', 'g') ~ '^0' THEN '62' || substr(regexp_replace(wa_phone, '\\D', '', 'g'), 2)
                    ELSE regexp_replace(wa_phone, '\\D', '', 'g')
                END AS norm_phone,
                agent_origin_id
            FROM agent_contact
            WHERE wa_phone IS NOT NULL AND trim(wa_phone) != ''
              AND COALESCE(source, '') NOT IN ('test_seed', 'waba_pilot_test')
        ),
        ho_norm AS (
            SELECT DISTINCT
                CASE
                    WHEN regexp_replace(wa_phone, '\\D', '', 'g') ~ '^0' THEN '62' || substr(regexp_replace(wa_phone, '\\D', '', 'g'), 2)
                    ELSE regexp_replace(wa_phone, '\\D', '', 'g')
                END AS norm_phone
            FROM homeowner_lead
            WHERE wa_phone IS NOT NULL AND trim(wa_phone) != ''
        ),
        matched_ac AS (
            SELECT DISTINCT ON (ip.phone)
                ip.phone,
                ac.agent_origin_id,
                sc.agent_name AS r123_name,
                sc.city AS r123_city,
                sc.agency_name AS r123_agency,
                sc.has_active_subscription,
                sc.is_active,
                sc.is_homeowner,
                sc.subscription_tier,
                sc.subscription_expired_date,
                sc.total_active_credits,
                sc.leads_last_30d
            FROM input_phones ip
            JOIN ac_norm ac ON ac.norm_phone = ip.phone
            LEFT JOIN agent_snapshot_current sc ON sc.agent_origin_id = ac.agent_origin_id
            ORDER BY ip.phone, COALESCE(sc.has_active_subscription, FALSE) DESC, sc.agent_origin_id DESC
        )
        SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json) FROM (
            SELECT
                ip.phone,
                (ma.agent_origin_id IS NOT NULL) AS in_agent_contact,
                ma.agent_origin_id,
                ma.r123_name,
                ma.r123_city,
                ma.r123_agency,
                ma.has_active_subscription,
                ma.is_active,
                ma.is_homeowner,
                ma.subscription_tier,
                ma.subscription_expired_date,
                ma.total_active_credits,
                ma.leads_last_30d,
                (ho.norm_phone IS NOT NULL) AS in_homeowner_lead
            FROM input_phones ip
            LEFT JOIN matched_ac ma ON ma.phone = ip.phone
            LEFT JOIN ho_norm ho ON ho.norm_phone = ip.phone
        ) t;
        """
        raw_json = _run_remote_psql_readonly(sql, timeout=120)
        for item in json.loads(raw_json):
            by_phone[item["phone"]] = item

    counts = {
        "total_unique_phones": len(rows),
        "TRULY_NEW_VERIFIED_AGENT": 0,
        "TRULY_NEW_NEEDS_REVIEW": 0,
        "WINBACK_EXPIRED_R123_AGENT": 0,
        "ACTIVE_R123_SUBSCRIBER": 0,
        "HOMEOWNER_IN_R123": 0,
        "SHARED_NEW_CONTACT": 0,
        "REJECTED_NOISE": 0,
    }

    csv_cols = [
        "master_category",
        "phone_canonical",
        "whatsapp_url",
        "entity_names",
        "profile_url",
        "sample_post_url",
        "roles",
        "qualities",
        "agencies",
        "unique_offers",
        "declared_listing_count",
        "observed_posts",
        "max_price_idr",
        "r123_agent_origin_id",
        "r123_name",
        "r123_city",
        "r123_agency",
        "r123_has_active_subscription",
        "r123_subscription_tier",
        "r123_expired_date",
        "r123_in_homeowner_lead",
    ]
    out_rows: list[dict[str, Any]] = []

    for r in rows:
        p = r["canonical_value"]
        m = by_phone.get(p, {})
        roles = [x for x in (r["roles"] or "").split(",") if x]
        quals = [x for x in (r["qualities"] or "").split(",") if x]
        is_shared = bool(r["is_shared_contact"])
        is_rejected = (roles and all(rl in {"vendor", "direct_owner"} for rl in roles)) or (
            quals and all(q == "rejected" for q in quals)
        )
        is_verified = "agent" in roles and "verified" in quals and not is_shared and not is_rejected

        if m.get("in_agent_contact"):
            if m.get("has_active_subscription"):
                cat = "ACTIVE_R123_SUBSCRIBER"
            elif m.get("is_homeowner"):
                cat = "HOMEOWNER_IN_R123"
            else:
                cat = "WINBACK_EXPIRED_R123_AGENT"
        elif m.get("in_homeowner_lead"):
            cat = "HOMEOWNER_IN_R123"
        else:
            if is_shared:
                cat = "SHARED_NEW_CONTACT"
            elif is_rejected:
                cat = "REJECTED_NOISE"
            elif is_verified:
                cat = "TRULY_NEW_VERIFIED_AGENT"
            else:
                cat = "TRULY_NEW_NEEDS_REVIEW"

        counts[cat] += 1
        sample_url = (r["sample_post_url"] or "").split("?__cft__")[0].split("&__cft__")[0]
        out_rows.append(
            {
                "master_category": cat,
                "phone_canonical": p,
                "whatsapp_url": f"https://wa.me/{p}" if r["contact_type"] == "mobile_id" else "",
                "entity_names": r["entity_names"] or "",
                "profile_url": r["profile_url"] or "",
                "sample_post_url": sample_url,
                "roles": "; ".join(roles),
                "qualities": "; ".join(quals),
                "agencies": r["agencies"] or "",
                "unique_offers": r["unique_offers"] or 0,
                "declared_listing_count": r["declared_listing_count"] if r["declared_listing_count"] is not None else "",
                "observed_posts": r["observed_posts"] or 0,
                "max_price_idr": r["max_price_idr"] or "",
                "r123_agent_origin_id": m.get("agent_origin_id") or "",
                "r123_name": (m.get("r123_name") or "").strip(),
                "r123_city": m.get("r123_city") or "",
                "r123_agency": m.get("r123_agency") or "",
                "r123_has_active_subscription": m.get("has_active_subscription") if m.get("in_agent_contact") else "",
                "r123_subscription_tier": m.get("subscription_tier") or "",
                "r123_expired_date": m.get("subscription_expired_date") or "",
                "r123_in_homeowner_lead": bool(m.get("in_homeowner_lead")),
            }
        )

    out_csv.parent.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_ALL, lineterminator="\r\n")
    writer.writerow(csv_cols)
    for row in out_rows:
        writer.writerow([sanitize_csv_cell(row.get(c, "")) for c in csv_cols])
    raw_bytes = ("\ufeff" + buf.getvalue()).encode("utf-8")
    tmp_csv = out_csv.with_name(f".{out_csv.name}.tmp.{os.getpid()}")
    tmp_csv.write_bytes(raw_bytes)
    os.replace(tmp_csv, out_csv)

    return {
        "counts": counts,
        "csv_path": str(out_csv),
        "csv_sha256": hashlib.sha256(raw_bytes).hexdigest(),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only sync & live cross-match vs Rumah123 production brains DB.")
    parser.add_argument("--skip-index-refresh", action="store_true")
    parser.add_argument("--out-csv", default=str(DEFAULT_OUT_CSV))
    args = parser.parse_args()

    result: dict[str, Any] = {}
    if not args.skip_index_refresh:
        result["index_refresh"] = refresh_sha256_index(DEFAULT_INDEX, DEFAULT_META)
        # Reload fresh index into collector.db via CLI
        cli_exe = Path(r"C:\Users\diedr\fb-scrapper\.venv\Scripts\r123-collect.exe")
        if cli_exe.exists():
            proc = subprocess.run(
                [str(cli_exe), "index", "--json"],
                cwd=r"C:\Users\diedr\fb-scrapper",
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=60,
            )
            result["collector_index_reload_rc"] = proc.returncode

    result["master_cross_match"] = cross_match_collector_vs_master(DEFAULT_DB, Path(args.out_csv))
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
