"""Read-only sync & 4-level deep cross-match against Rumah123 production master DB (brains).

Strictly enforces PostgreSQL `SET default_transaction_read_only = on;` on every query.
4-Level Deduplication against 353,405 production agents + 140,645 homeowner leads:
  Level 1: Exact normalized phone OR last-9-digit phone match (`agent_contact` + `homeowner_lead`).
  Level 2: Exact email match (`agent_contact.email`) for agents using a 2nd phone number.
  Level 3: Multi-word normalized full-name match (`agent_snapshot_current.agent_name`, >=2 words & >=10 chars)
           to flag possible 2nd-phone existing R123 accounts separately (`POSSIBLE_R123_BY_NAME`).
  Level 4: `STRICTLY_NEW_VERIFIED_AGENT` = 0 hits across phone, last-9-digits, email, multi-word name, AND homeowner_lead!
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import re
import sqlite3
import subprocess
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


def _norm_name(raw: str) -> str:
    cleaned = re.sub(r"\([^)]*\)", " ", raw or "")
    cleaned = re.sub(r"[^a-zA-Z\s]", " ", cleaned).lower()
    cleaned = re.sub(r"\b(pt|cv|bapak|ibu|pak|bu|h|hj|dr|drs|property|properti|agen|agent|broker)\b", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def _esc_sql(s: str) -> str:
    return (s or "").replace("'", "''")


def _run_remote_psql_readonly(sql: str, timeout: int = 150) -> str:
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
        raise RuntimeError(f"SHA-256 index sync failed: {proc.stderr.strip()}")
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
               MAX(e.declared_listing_count) AS declared_listing_count,
               GROUP_CONCAT(DISTINCT e.service_areas_json) AS areas_blobs,
               GROUP_CONCAT(DISTINCT e.discovery_cities_json) AS disc_blobs,
               (SELECT ea.alias_value FROM entity_contact_claim ecc2 JOIN entity_alias ea ON ea.entity_id = ecc2.entity_id WHERE ecc2.contact_id = cp.contact_id AND ea.alias_type = 'profile_url' LIMIT 1) AS profile_url,
               (SELECT sp.canonical_url FROM entity_contact_claim ecc3 JOIN post_observation po ON po.observation_id = ecc3.evidence_observation_id JOIN source_post sp ON sp.source_post_id = po.source_post_id WHERE ecc3.contact_id = cp.contact_id ORDER BY po.observed_at DESC LIMIT 1) AS sample_post_url,
               (SELECT GROUP_CONCAT(DISTINCT sp2.platform) FROM entity_contact_claim ecc3p JOIN post_observation po_p ON po_p.observation_id = ecc3p.evidence_observation_id JOIN source_post sp2 ON sp2.source_post_id = po_p.source_post_id WHERE ecc3p.contact_id = cp.contact_id) AS platforms,
               (SELECT po_ex.excerpt FROM entity_contact_claim ecc3x JOIN post_observation po_ex ON po_ex.observation_id = ecc3x.evidence_observation_id WHERE ecc3x.contact_id = cp.contact_id ORDER BY po_ex.observed_at DESC LIMIT 1) AS sample_excerpt,
               (SELECT COUNT(DISTINCT lo.offer_id) FROM entity_contact_claim ecc4 JOIN listing_offer lo ON lo.entity_id = ecc4.entity_id WHERE ecc4.contact_id = cp.contact_id) AS unique_offers,
               (SELECT COUNT(DISTINCT po2.source_post_id) FROM entity_contact_claim ecc5 JOIN post_observation po2 ON po2.observation_id = ecc5.evidence_observation_id WHERE ecc5.contact_id = cp.contact_id) AS observed_posts,
               (SELECT MAX(lo2.price_idr) FROM entity_contact_claim ecc6 JOIN listing_offer lo2 ON lo2.entity_id = ecc6.entity_id WHERE ecc6.contact_id = cp.contact_id) AS max_price_idr,
               (SELECT GROUP_CONCAT(DISTINCT a.network_name) FROM entity_contact_claim ecc7 JOIN entity_agency_claim eac ON eac.entity_id = ecc7.entity_id JOIN agency a ON a.agency_id = eac.agency_id WHERE ecc7.contact_id = cp.contact_id) AS agencies,
               (SELECT GROUP_CONCAT(DISTINCT NULLIF(a2.branch_name, '')) FROM entity_contact_claim ecc7b JOIN entity_agency_claim eac2 ON eac2.entity_id = ecc7b.entity_id JOIN agency a2 ON a2.agency_id = eac2.agency_id WHERE ecc7b.contact_id = cp.contact_id) AS agency_branches,
               (SELECT ca.priority_tier FROM entity_contact_claim ecc8 JOIN commercial_assessment ca ON ca.entity_id = ecc8.entity_id WHERE ecc8.contact_id = cp.contact_id ORDER BY CASE ca.priority_tier WHEN 'P1_HIGH' THEN 0 WHEN 'P2_MEDIUM' THEN 1 WHEN 'P3_LOW' THEN 2 ELSE 3 END LIMIT 1) AS commercial_priority
        FROM contact_point cp
        LEFT JOIN entity_contact_claim ecc ON ecc.contact_id = cp.contact_id AND ecc.status != 'revoked'
        LEFT JOIN entity e ON e.entity_id = ecc.entity_id
        WHERE cp.contact_type IN ('mobile_id', 'landline_id')
        GROUP BY cp.contact_id
        ORDER BY cp.created_at DESC
        """
    ).fetchall()

    phone_emails: dict[str, str] = {}
    for er in db.execute(
        """
        SELECT cp1.canonical_value AS phone, cp2.canonical_value AS email
        FROM contact_point cp1
        JOIN entity_contact_claim ecc1 ON ecc1.contact_id = cp1.contact_id
        JOIN entity_contact_claim ecc2 ON ecc2.entity_id = ecc1.entity_id
        JOIN contact_point cp2 ON cp2.contact_id = ecc2.contact_id AND cp2.contact_type = 'email'
        WHERE cp1.contact_type IN ('mobile_id', 'landline_id')
        """
    ):
        if er["phone"] not in phone_emails and er["email"]:
            phone_emails[er["phone"]] = er["email"].strip().lower()
    db.close()

    # Level 1: Phone + Last-9-digit match in chunks of 1,800
    clean_phones = [r["canonical_value"] for r in rows if r["canonical_value"] and r["canonical_value"].isdigit()]
    by_phone: dict[str, dict[str, Any]] = {}
    for i in range(0, len(clean_phones), 1800):
        chunk = clean_phones[i : i + 1800]
        vals_sql = ",".join(f"('{p}')" for p in chunk)
        sql = f"""
        WITH input_phones(phone) AS (VALUES {vals_sql}),
        ac_norm AS (
            SELECT
                CASE
                    WHEN regexp_replace(wa_phone, '\\D', '', 'g') ~ '^0' THEN '62' || substr(regexp_replace(wa_phone, '\\D', '', 'g'), 2)
                    ELSE regexp_replace(wa_phone, '\\D', '', 'g')
                END AS norm_phone,
                right(regexp_replace(wa_phone, '\\D', '', 'g'), 9) AS last9,
                agent_origin_id
            FROM agent_contact
            WHERE wa_phone IS NOT NULL AND trim(wa_phone) != ''
              AND COALESCE(source, '') NOT IN ('test_seed', 'waba_pilot_test')
        ),
        ho_norm AS (
            SELECT DISTINCT right(regexp_replace(wa_phone, '\\D', '', 'g'), 9) AS last9
            FROM homeowner_lead
            WHERE wa_phone IS NOT NULL AND length(regexp_replace(wa_phone, '\\D', '', 'g')) >= 9
        ),
        raw_matches AS (
            SELECT ip.phone, TRUE AS exact_phone_match, ac.agent_origin_id
            FROM input_phones ip
            JOIN ac_norm ac ON ac.norm_phone = ip.phone
            UNION ALL
            SELECT ip.phone, FALSE AS exact_phone_match, ac.agent_origin_id
            FROM input_phones ip
            JOIN ac_norm ac ON ac.last9 = right(ip.phone, 9)
            WHERE length(ip.phone) >= 9
        ),
        matched_ac AS (
            SELECT DISTINCT ON (rm.phone)
                rm.phone,
                rm.exact_phone_match,
                rm.agent_origin_id,
                sc.agent_name AS r123_name,
                sc.city AS r123_city,
                sc.agency_name AS r123_agency,
                sc.has_active_subscription,
                sc.is_homeowner,
                sc.subscription_tier,
                sc.subscription_expired_date
            FROM raw_matches rm
            LEFT JOIN agent_snapshot_current sc ON sc.agent_origin_id = rm.agent_origin_id
            ORDER BY rm.phone, rm.exact_phone_match DESC, COALESCE(sc.has_active_subscription, FALSE) DESC, rm.agent_origin_id DESC
        )
        SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json) FROM (
            SELECT
                ip.phone,
                (ma.agent_origin_id IS NOT NULL) AS in_agent_contact,
                ma.exact_phone_match,
                ma.agent_origin_id,
                ma.r123_name,
                ma.r123_city,
                ma.r123_agency,
                ma.has_active_subscription,
                ma.is_homeowner,
                ma.subscription_tier,
                ma.subscription_expired_date,
                (ho.last9 IS NOT NULL) AS in_homeowner_lead
            FROM input_phones ip
            LEFT JOIN matched_ac ma ON ma.phone = ip.phone
            LEFT JOIN ho_norm ho ON length(ip.phone) >= 9 AND ho.last9 = right(ip.phone, 9)
        ) t;
        """
        for item in json.loads(_run_remote_psql_readonly(sql, timeout=150)):
            by_phone[item["phone"]] = item

    # Level 2 & 3: Check emails & multi-word full names ONLY for phones not already matched by Level 1
    unmatched_emails: set[str] = set()
    unmatched_names: set[str] = set()
    for r in rows:
        p = r["canonical_value"]
        m = by_phone.get(p, {})
        if m.get("in_agent_contact") or m.get("in_homeowner_lead"):
            continue
        em = phone_emails.get(p, "")
        if em and "@" in em:
            unmatched_emails.add(em)
        nn = _norm_name(r["entity_names"] or "")
        if len(nn) >= 10 and len(nn.split()) >= 2:
            unmatched_names.add(nn)

    by_email: dict[str, dict[str, Any]] = {}
    email_list = sorted(unmatched_emails)
    for i in range(0, len(email_list), 2000):
        chunk = email_list[i : i + 2000]
        vals = ",".join(f"('{_esc_sql(e)}')" for e in chunk)
        sql_e = f"""
        WITH in_e(em) AS (VALUES {vals})
        SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json) FROM (
            SELECT DISTINCT ON (in_e.em)
                in_e.em AS email,
                ac.agent_origin_id,
                sc.agent_name AS r123_name,
                sc.city AS r123_city,
                sc.agency_name AS r123_agency,
                sc.has_active_subscription,
                sc.subscription_tier,
                sc.subscription_expired_date
            FROM in_e
            JOIN agent_contact ac ON lower(trim(ac.email)) = in_e.em
              AND COALESCE(ac.source, '') NOT IN ('test_seed', 'waba_pilot_test')
            LEFT JOIN agent_snapshot_current sc ON sc.agent_origin_id = ac.agent_origin_id
            ORDER BY in_e.em, COALESCE(sc.has_active_subscription, FALSE) DESC, ac.agent_origin_id DESC
        ) t;
        """
        for item in json.loads(_run_remote_psql_readonly(sql_e, timeout=120)):
            by_email[item["email"]] = item

    by_name: dict[str, dict[str, Any]] = {}
    name_list = sorted(unmatched_names)
    for i in range(0, len(name_list), 2000):
        chunk = name_list[i : i + 2000]
        vals = ",".join(f"('{_esc_sql(n)}')" for n in chunk)
        sql_n = f"""
        WITH in_n(nn) AS (VALUES {vals}),
        sc_norm AS (
            SELECT
                agent_origin_id, agent_name, city, agency_name, has_active_subscription,
                subscription_tier, subscription_expired_date,
                trim(regexp_replace(regexp_replace(lower(regexp_replace(agent_name, '\\([^)]*\\)', ' ', 'g')), '[^a-z\\s]', ' ', 'g'), '\\s+', ' ', 'g')) AS nn
            FROM agent_snapshot_current
            WHERE agent_name IS NOT NULL AND length(trim(agent_name)) >= 10
        )
        SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json) FROM (
            SELECT DISTINCT ON (in_n.nn)
                in_n.nn AS norm_name,
                sc.agent_origin_id,
                sc.agent_name AS r123_name,
                sc.city AS r123_city,
                sc.agency_name AS r123_agency,
                sc.has_active_subscription,
                sc.subscription_tier,
                sc.subscription_expired_date
            FROM in_n
            JOIN sc_norm sc ON sc.nn = in_n.nn
            ORDER BY in_n.nn, COALESCE(sc.has_active_subscription, FALSE) DESC, sc.agent_origin_id DESC
        ) t;
        """
        for item in json.loads(_run_remote_psql_readonly(sql_n, timeout=120)):
            by_name[item["norm_name"]] = item

    counts = {
        "total_unique_phones": len(rows),
        "STRICTLY_NEW_VERIFIED_AGENT": 0,
        "POSSIBLE_R123_BY_EMAIL": 0,
        "POSSIBLE_R123_BY_NAME": 0,
        "TRULY_NEW_NEEDS_REVIEW": 0,
        "WINBACK_EXPIRED_R123_AGENT": 0,
        "ACTIVE_R123_SUBSCRIBER": 0,
        "HOMEOWNER_IN_R123": 0,
        "SHARED_NEW_CONTACT": 0,
        "REJECTED_NOISE": 0,
    }

    csv_cols = [
        "master_category",
        "match_evidence",
        "commercial_priority",
        "source_channel",
        "phone_canonical",
        "whatsapp_url",
        "entity_names",
        "email",
        "agency_network",
        "agency_branch",
        "service_areas",
        "discovery_cities",
        "total_listings",
        "declared_listing_count",
        "unique_offers",
        "observed_posts",
        "max_price_idr",
        "profile_url",
        "sample_post_url",
        "roles",
        "qualities",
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

    def _parse_json_list_blobs(blobs_raw: str | None) -> list[str]:
        vals: list[str] = []
        seen_v: set[str] = set()
        for blob in (blobs_raw or "").split("],["):
            fixed = blob
            if fixed and not fixed.startswith("["):
                fixed = "[" + fixed
            if fixed and not fixed.endswith("]"):
                fixed = fixed + "]"
            try:
                for x in json.loads(fixed):
                    s = str(x or "").strip()
                    if s and s.lower() not in seen_v:
                        seen_v.add(s.lower())
                        vals.append(s)
            except Exception:
                pass
        return vals

    def _extract_rich_branch_and_area(excerpt: str, agencies: str, branches: str) -> tuple[str, str]:
        ex = excerpt or ""
        full_branch = branches or ""
        extra_area = ""
        # Brighton: "Saya agen properti Brighton Vision Gading Serpong (Business Manager). Wilayah: Gading Serpong - Tangerang."
        m_br = re.search(r"Saya agen properti\s+(Brighton[^(.]{2,70})\s*\(", ex)
        if m_br:
            full_branch = m_br.group(1).strip()
        m_wil = re.search(r"Wilayah:\s*([^.\n]{2,80})", ex)
        if m_wil:
            extra_area = m_wil.group(1).strip()
        # PropNex: "Saya agen properti PropNex Platinum (...)"
        m_pn = re.search(r"Saya agen properti\s+(PropNex\s+[^(.]{2,60})\s*\(", ex)
        if m_pn:
            full_branch = m_pn.group(1).strip()
        # Discovery: "Saya agen properti Discovery Property <branch>."
        m_dc = re.search(r"Saya agen properti\s+(Discovery Property[^.\n]{0,60})\.", ex)
        if m_dc and not full_branch:
            full_branch = m_dc.group(1).strip()
        # Asia One: line right after phone is branch/area
        if "Asia One Property" in (agencies or "") and not full_branch:
            lines = [ln.strip() for ln in ex.splitlines() if ln.strip()]
            for idx_l, ln in enumerate(lines):
                if re.match(r"^\+?628\d{7,}$|^08\d{7,}$", ln) and idx_l + 1 < len(lines):
                    cand = lines[idx_l + 1]
                    if not cand.isdigit() and "properti" not in cand.lower():
                        full_branch = f"Asia One {cand}"
                        extra_area = cand
                    break
        return full_branch, extra_area

    for r in rows:
        p = r["canonical_value"]
        em = phone_emails.get(p, "")
        nn = _norm_name(r["entity_names"] or "")
        m = by_phone.get(p, {})
        em_m = by_email.get(em) if em else None
        nm_m = by_name.get(nn) if (len(nn) >= 10 and len(nn.split()) >= 2) else None

        roles = [x for x in (r["roles"] or "").split(",") if x]
        quals = [x for x in (r["qualities"] or "").split(",") if x]
        is_shared = bool(r["is_shared_contact"])
        is_rejected = (roles and all(rl in {"vendor", "direct_owner"} for rl in roles)) or (
            quals and all(q == "rejected" for q in quals)
        )
        is_verified = "agent" in roles and "verified" in quals and not is_shared and not is_rejected

        matched_meta = m
        evidence = "no_match_in_r123_master"

        if m.get("in_agent_contact"):
            evidence = "exact_phone_match" if m.get("exact_phone_match") else "last9_phone_match"
            if m.get("has_active_subscription"):
                cat = "ACTIVE_R123_SUBSCRIBER"
            elif m.get("is_homeowner"):
                cat = "HOMEOWNER_IN_R123"
            else:
                cat = "WINBACK_EXPIRED_R123_AGENT"
        elif m.get("in_homeowner_lead"):
            evidence = "homeowner_lead_phone_match"
            cat = "HOMEOWNER_IN_R123"
        elif em_m:
            matched_meta = em_m
            evidence = "email_match_second_phone"
            cat = "POSSIBLE_R123_BY_EMAIL"
        elif nm_m and is_verified:
            matched_meta = nm_m
            evidence = "exact_full_name_match_second_phone"
            cat = "POSSIBLE_R123_BY_NAME"
        else:
            if is_shared:
                cat = "SHARED_NEW_CONTACT"
            elif is_rejected:
                cat = "REJECTED_NOISE"
            elif is_verified:
                cat = "STRICTLY_NEW_VERIFIED_AGENT"
            else:
                cat = "TRULY_NEW_NEEDS_REVIEW"

        counts[cat] += 1
        sample_url = (r["sample_post_url"] or "").split("?__cft__")[0].split("&__cft__")[0]
        areas_list = _parse_json_list_blobs(r["areas_blobs"])
        disc_list = _parse_json_list_blobs(r["disc_blobs"])
        rich_branch, extra_area = _extract_rich_branch_and_area(
            r["sample_excerpt"] or "", r["agencies"] or "", r["agency_branches"] or ""
        )
        if extra_area and extra_area.lower() not in {a.lower() for a in areas_list}:
            areas_list.insert(0, extra_area)
        if not areas_list:
            specific_disc = [d for d in disc_list if d.lower() not in {"indonesia", "nasional", "custom"}]
            areas_list = specific_disc
        plats = sorted({x.strip() for x in (r["platforms"] or "").split(",") if x.strip()})
        decl_cnt = int(r["declared_listing_count"]) if r["declared_listing_count"] is not None else None
        uniq_off = int(r["unique_offers"] or 0)
        total_lst = max(decl_cnt or 0, uniq_off)

        out_rows.append(
            {
                "master_category": cat,
                "match_evidence": evidence,
                "commercial_priority": r["commercial_priority"] or "HOLD_REVIEW",
                "source_channel": "+".join(plats) if plats else "unknown",
                "phone_canonical": p,
                "whatsapp_url": f"https://wa.me/{p}" if r["contact_type"] == "mobile_id" else "",
                "entity_names": r["entity_names"] or "",
                "email": em,
                "agency_network": r["agencies"] or "",
                "agency_branch": rich_branch,
                "service_areas": "; ".join(areas_list),
                "discovery_cities": "; ".join(disc_list),
                "total_listings": total_lst,
                "declared_listing_count": decl_cnt if decl_cnt is not None else "",
                "unique_offers": uniq_off,
                "observed_posts": r["observed_posts"] or 0,
                "max_price_idr": r["max_price_idr"] or "",
                "profile_url": r["profile_url"] or "",
                "sample_post_url": sample_url,
                "roles": "; ".join(roles),
                "qualities": "; ".join(quals),
                "r123_agent_origin_id": matched_meta.get("agent_origin_id") or "",
                "r123_name": (matched_meta.get("r123_name") or "").strip(),
                "r123_city": matched_meta.get("r123_city") or "",
                "r123_agency": matched_meta.get("r123_agency") or "",
                "r123_has_active_subscription": matched_meta.get("has_active_subscription") if matched_meta.get("agent_origin_id") else "",
                "r123_subscription_tier": matched_meta.get("subscription_tier") or "",
                "r123_expired_date": matched_meta.get("subscription_expired_date") or "",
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

    # Standalone ultra-clean CSV sorted by highest listing inventory first (total_listings DESC)
    strict_rows = sorted(
        [row for row in out_rows if row["master_category"] == "STRICTLY_NEW_VERIFIED_AGENT"],
        key=lambda x: (-int(x["total_listings"] or 0), x["agency_network"], x["entity_names"]),
    )
    strict_path = out_csv.with_name("strictly-new-verified-agents-latest.csv")
    buf2 = io.StringIO()
    w2 = csv.writer(buf2, quoting=csv.QUOTE_ALL, lineterminator="\r\n")
    w2.writerow(csv_cols)
    for row in strict_rows:
        w2.writerow([sanitize_csv_cell(row.get(c, "")) for c in csv_cols])
    raw2 = ("\ufeff" + buf2.getvalue()).encode("utf-8")
    tmp2 = strict_path.with_name(f".{strict_path.name}.tmp.{os.getpid()}")
    tmp2.write_bytes(raw2)
    os.replace(tmp2, strict_path)

    return {
        "counts": counts,
        "csv_path": str(out_csv),
        "strictly_new_csv_path": str(strict_path),
        "strictly_new_count": len(strict_rows),
        "csv_sha256": hashlib.sha256(raw_bytes).hexdigest(),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only sync & 4-level deep cross-match vs Rumah123 production brains DB.")
    parser.add_argument("--skip-index-refresh", action="store_true")
    parser.add_argument("--out-csv", default=str(DEFAULT_OUT_CSV))
    args = parser.parse_args()

    result: dict[str, Any] = {}
    if not args.skip_index_refresh:
        result["index_refresh"] = refresh_sha256_index(DEFAULT_INDEX, DEFAULT_META)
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
