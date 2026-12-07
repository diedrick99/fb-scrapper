from __future__ import annotations

import hashlib
import json
import uuid
from typing import Any

from r123_collector.account_index import AccountIndexService
from r123_collector.db import CollectorDB, utc_iso
from r123_collector.extractors import (
    classify_business_role,
    extract_property_signals,
    is_likely_group_header,
    parse_observed_date,
)
from r123_collector.normalizer import (
    build_profile_url,
    extract_contacts_from_text_and_links,
    extract_platform_post_id,
    mask_phone,
)


def _merge_list(existing: list[str], incoming: list[str]) -> list[str]:
    result = list(existing)
    seen = {v.lower() for v in result}
    for val in incoming:
        cleaned = (val or "").strip()
        if cleaned and cleaned.lower() not in seen:
            seen.add(cleaned.lower())
            result.append(cleaned)
    return result


class EntityResolver:
    """Resolve observations into separate entities, contacts, agencies, offers, clusters, and assessments."""

    def __init__(self, db: CollectorDB, account_index: AccountIndexService | None = None) -> None:
        self.db = db
        self.account_index = account_index

    def _find_or_create_entity(
        self,
        *,
        platform: str,
        author_platform_id: str,
        author_name: str,
        profile_url: str = "",
        declared_listing_count: int | None = None,
        role_verdict: dict[str, Any],
        service_areas: list[str],
        discovery_city: str,
        observation_id: str,
    ) -> str:
        now = utc_iso()
        with self.db.connect(immediate=True) as conn:
            entity_id: str | None = None

            # Strong identity match: exact platform author ID.
            if author_platform_id:
                row = conn.execute(
                    """
                    SELECT e.entity_id, e.merged_into_entity_id
                    FROM entity_alias a
                    JOIN entity e ON e.entity_id = a.entity_id
                    WHERE a.alias_type = ? AND a.alias_value = ?
                    LIMIT 1
                    """,
                    (f"{platform}_author_id", author_platform_id),
                ).fetchone()
                if row:
                    entity_id = row["merged_into_entity_id"] or row["entity_id"]

            if not entity_id:
                entity_id = f"ent_{uuid.uuid4().hex[:14]}"
                entity_type = (
                    "agency_office"
                    if role_verdict["role_class"] == "agency_office"
                    else "individual"
                    if role_verdict["role_class"] in {"agent", "developer_inhouse", "direct_owner"}
                    else "unresolved"
                )
                conn.execute(
                    """
                    INSERT INTO entity (
                        entity_id, entity_type, display_name, role_class, role_reasons_json,
                        identity_quality, service_areas_json, discovery_cities_json,
                        declared_listing_count, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        entity_id,
                        entity_type,
                        author_name,
                        role_verdict["role_class"],
                        json.dumps(role_verdict["reasons"], ensure_ascii=False),
                        role_verdict["identity_quality"],
                        json.dumps(service_areas, ensure_ascii=False),
                        json.dumps([discovery_city] if discovery_city else [], ensure_ascii=False),
                        declared_listing_count,
                        now,
                        now,
                    ),
                )
            else:
                cur_ent = conn.execute("SELECT * FROM entity WHERE entity_id = ?", (entity_id,)).fetchone()
                merged_areas = _merge_list(json.loads(cur_ent["service_areas_json"] or "[]"), service_areas)
                merged_disc = _merge_list(
                    json.loads(cur_ent["discovery_cities_json"] or "[]"),
                    [discovery_city] if discovery_city else [],
                )
                merged_reasons = _merge_list(
                    json.loads(cur_ent["role_reasons_json"] or "[]"),
                    role_verdict["reasons"],
                )
                # Upgrade identity quality upward from ambiguous/provisional to verified; never promote rejected -> ambiguous.
                quality_rank = {"rejected": 0, "ambiguous": 1, "provisional": 2, "verified": 3}
                cur_q = cur_ent["identity_quality"]
                inc_q = role_verdict["identity_quality"]
                if cur_q == "rejected" and inc_q != "verified":
                    new_quality = "rejected"
                elif quality_rank.get(inc_q, 0) > quality_rank.get(cur_q, 0):
                    new_quality = inc_q
                else:
                    new_quality = cur_q
                new_role = (
                    role_verdict["role_class"]
                    if cur_ent["role_class"] == "unknown" and role_verdict["role_class"] != "unknown"
                    else cur_ent["role_class"]
                )
                display_name = cur_ent["display_name"] or author_name
                cur_decl = cur_ent["declared_listing_count"] if "declared_listing_count" in cur_ent.keys() else None
                if declared_listing_count is not None:
                    new_decl = max(int(cur_decl or 0), int(declared_listing_count))
                else:
                    new_decl = cur_decl
                conn.execute(
                    """
                    UPDATE entity
                    SET display_name = ?, role_class = ?, role_reasons_json = ?,
                        identity_quality = ?, service_areas_json = ?, discovery_cities_json = ?,
                        declared_listing_count = ?, updated_at = ?
                    WHERE entity_id = ?
                    """,
                    (
                        display_name,
                        new_role,
                        json.dumps(merged_reasons, ensure_ascii=False),
                        new_quality,
                        json.dumps(merged_areas, ensure_ascii=False),
                        json.dumps(merged_disc, ensure_ascii=False),
                        new_decl,
                        now,
                        entity_id,
                    ),
                )

            if author_platform_id:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO entity_alias (
                        alias_id, entity_id, alias_type, alias_value, evidence_observation_id, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"als_{uuid.uuid4().hex[:12]}",
                        entity_id,
                        f"{platform}_author_id",
                        author_platform_id,
                        observation_id,
                        now,
                    ),
                )
            if author_name:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO entity_alias (
                        alias_id, entity_id, alias_type, alias_value, evidence_observation_id, created_at
                    ) VALUES (?, ?, 'observed_name', ?, ?, ?)
                    """,
                    (
                        f"als_{uuid.uuid4().hex[:12]}",
                        entity_id,
                        author_name,
                        observation_id,
                        now,
                    ),
                )
            resolved_profile = build_profile_url(platform, author_platform_id, profile_url)
            if resolved_profile:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO entity_alias (
                        alias_id, entity_id, alias_type, alias_value, evidence_observation_id, created_at
                    ) VALUES (?, ?, 'profile_url', ?, ?, ?)
                    """,
                    (
                        f"als_{uuid.uuid4().hex[:12]}",
                        entity_id,
                        resolved_profile,
                        observation_id,
                        now,
                    ),
                )
        return entity_id

    def _link_contacts(
        self,
        *,
        entity_id: str,
        contacts: list[dict[str, str]],
        observation_id: str,
        role_class: str,
    ) -> list[dict[str, Any]]:
        """Persist contacts separately from entities and flag shared business contacts automatically."""
        now = utc_iso()
        linked: list[dict[str, Any]] = []

        with self.db.connect(immediate=True) as conn:
            for c in contacts:
                cid_hash = hashlib.sha256(
                    f"{c['contact_type']}:{c['canonical_value']}:{c['norm_version']}".encode()
                ).hexdigest()[:14]
                contact_id = f"cnt_{cid_hash}"

                conn.execute(
                    """
                    INSERT OR IGNORE INTO contact_point (
                        contact_id, contact_type, canonical_value, raw_value,
                        norm_version, sha256_fingerprint, is_shared_contact, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 0, ?)
                    """,
                    (
                        contact_id,
                        c["contact_type"],
                        c["canonical_value"],
                        c["raw_value"],
                        c["norm_version"],
                        c["sha256_fingerprint"],
                        now,
                    ),
                )
                row = conn.execute(
                    """
                    SELECT * FROM contact_point
                    WHERE contact_type = ? AND canonical_value = ? AND norm_version = ?
                    """,
                    (c["contact_type"], c["canonical_value"], c["norm_version"]),
                ).fetchone()
                actual_cid = str(row["contact_id"])

                ownership = (
                    "office"
                    if c["contact_type"] == "landline_id" or role_class == "agency_office"
                    else "individual"
                    if len(contacts) == 1
                    else "unknown"
                )
                conf = 0.85 if ownership == "individual" else 0.55

                conn.execute(
                    """
                    INSERT OR IGNORE INTO entity_contact_claim (
                        claim_id, entity_id, contact_id, ownership_type, confidence,
                        evidence_observation_id, status, observed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 'active', ?)
                    """,
                    (
                        f"clm_{uuid.uuid4().hex[:12]}",
                        entity_id,
                        actual_cid,
                        ownership,
                        conf,
                        observation_id,
                        now,
                    ),
                )

                distinct_entities = conn.execute(
                    """
                    SELECT COUNT(DISTINCT COALESCE(e.merged_into_entity_id, e.entity_id)) AS cnt
                    FROM entity_contact_claim ecc
                    JOIN entity e ON e.entity_id = ecc.entity_id
                    WHERE ecc.contact_id = ? AND ecc.status != 'revoked'
                    """,
                    (actual_cid,),
                ).fetchone()["cnt"]

                is_shared = bool(row["is_shared_contact"]) or int(distinct_entities) > 1 or c["contact_type"] == "landline_id"
                if is_shared and not row["is_shared_contact"]:
                    conn.execute(
                        "UPDATE contact_point SET is_shared_contact = 1 WHERE contact_id = ?",
                        (actual_cid,),
                    )
                    conn.execute(
                        """
                        UPDATE entity_contact_claim
                        SET ownership_type = 'office', status = 'conflicted'
                        WHERE contact_id = ? AND status = 'active'
                        """,
                        (actual_cid,),
                    )

                if is_shared:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO review_task (
                            review_id, entity_id, reason_code, reason_detail, status, created_at
                        ) VALUES (?, ?, 'shared_business_contact', ?, 'pending', ?)
                        """,
                        (
                            f"rev_{uuid.uuid4().hex[:12]}",
                            entity_id,
                            f"Contact {mask_phone(c['canonical_value'])} is linked to {distinct_entities} entity/entities or office landline.",
                            now,
                        ),
                    )

                linked.append(
                    {
                        "contact_id": actual_cid,
                        "contact_type": c["contact_type"],
                        "canonical_value": c["canonical_value"],
                        "sha256_fingerprint": c["sha256_fingerprint"],
                        "is_shared_contact": is_shared,
                    }
                )
        return linked

    def _link_agency_and_offer(
        self,
        *,
        entity_id: str,
        observation_id: str,
        signals: dict[str, Any],
        observed_at: str,
    ) -> None:
        now = utc_iso()
        with self.db.connect(immediate=True) as conn:
            if signals.get("agency_network"):
                ag_net = str(signals["agency_network"])
                ag_branch = str(signals.get("agency_branch") or "")
                ag_id = f"agy_{hashlib.sha256(f'{ag_net.lower()}:{ag_branch.lower()}'.encode()).hexdigest()[:12]}"
                conn.execute(
                    """
                    INSERT OR IGNORE INTO agency (agency_id, network_name, branch_name, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (ag_id, ag_net, ag_branch, now),
                )
                ag_row = conn.execute(
                    """
                    SELECT agency_id FROM agency
                    WHERE agency_id = ?
                       OR (lower(network_name) = lower(?) AND lower(branch_name) = lower(?))
                    LIMIT 1
                    """,
                    (ag_id, ag_net, ag_branch),
                ).fetchone()
                resolved_ag_id = str(ag_row["agency_id"]) if ag_row else ag_id
                conn.execute(
                    """
                    INSERT OR IGNORE INTO entity_agency_claim (
                        claim_id, entity_id, agency_id, role_label, evidence_observation_id, observed_at
                    ) VALUES (?, ?, ?, 'observed_affiliation', ?, ?)
                    """,
                    (f"eac_{uuid.uuid4().hex[:12]}", entity_id, resolved_ag_id, observation_id, now),
                )

            if not signals.get("primary_property_type") and not signals.get("price_idr"):
                return

            city = signals["service_areas"][0] if signals["service_areas"] else ""
            ptype = signals["primary_property_type"]
            lt = signals.get("land_area_m2")
            lb = signals.get("building_area_m2")
            kt = signals.get("bedrooms")
            price = signals.get("price_idr")

            # Conservative clustering: require property type + city + at least two concrete physical/price signals.
            cluster_id: str | None = None
            signal_count = sum(1 for x in (lt, lb, kt, price) if x is not None)
            if city and ptype and signal_count >= 2:
                price_bucket = round(price / 50_000_000) * 50 if price else 0
                c_key_raw = f"{city.lower()}|{ptype}|{lt or 0}|{lb or 0}|{kt or 0}|{price_bucket}"
                c_hash = hashlib.sha256(c_key_raw.encode()).hexdigest()[:14]
                cluster_id = f"cls_{c_hash}"
                conn.execute(
                    """
                    INSERT OR IGNORE INTO property_cluster (cluster_id, cluster_key, city, property_type, specs_summary, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        cluster_id,
                        c_key_raw,
                        city,
                        ptype,
                        f"LT={lt or '?'} LB={lb or '?'} KT={kt or '?'}",
                        now,
                    ),
                )
                cluster_row = conn.execute(
                    "SELECT cluster_id FROM property_cluster WHERE cluster_key = ?",
                    (c_key_raw,),
                ).fetchone()
                cluster_id = str(cluster_row["cluster_id"])

            offer_sig = (
                f"{entity_id}|{city.lower()}|{ptype}|{signals['transaction_type']}|"
                f"{lt or ''}|{lb or ''}|{price or ''}|{signals['title_excerpt'].lower()[:80]}"
            )
            offer_key = hashlib.sha256(offer_sig.encode()).hexdigest()[:18]
            conn.execute(
                """
                INSERT OR IGNORE INTO listing_offer (
                    offer_id, offer_key, entity_id, observation_id, property_type, transaction_type,
                    market_segment, city, price_idr, price_raw, land_area_m2, building_area_m2,
                    bedrooms, certificate, title_excerpt, cluster_id, observed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"ofr_{offer_key[:14]}",
                    offer_key,
                    entity_id,
                    observation_id,
                    ptype,
                    signals["transaction_type"],
                    signals["market_segment"],
                    city,
                    price,
                    signals["price_raw"],
                    lt,
                    lb,
                    kt,
                    signals["certificate"],
                    signals["title_excerpt"],
                    cluster_id,
                    observed_at,
                ),
            )

    def _run_account_match_and_assess(self, entity_id: str, linked_contacts: list[dict[str, Any]]) -> dict[str, Any]:
        now = utc_iso()
        with self.db.connect(immediate=True) as conn:
            ent = conn.execute("SELECT * FROM entity WHERE entity_id = ?", (entity_id,)).fetchone()
            if not ent:
                return {}

            # Separate counts: observed_posts vs unique_offers vs estimated_clusters (PLAN Section 6.1 & 7.4).
            observed_posts = conn.execute(
                """
                SELECT COUNT(DISTINCT po.source_post_id)
                FROM entity_contact_claim ecc
                JOIN post_observation po ON po.observation_id = ecc.evidence_observation_id
                WHERE ecc.entity_id = ?
                """,
                (entity_id,),
            ).fetchone()[0]
            unique_offers = conn.execute(
                "SELECT COUNT(*) FROM listing_offer WHERE entity_id = ?",
                (entity_id,),
            ).fetchone()[0]
            distinct_offer_titles = conn.execute(
                "SELECT COUNT(DISTINCT lower(trim(title_excerpt))) FROM listing_offer WHERE entity_id = ? AND trim(title_excerpt) != ''",
                (entity_id,),
            ).fetchone()[0]
            estimated_clusters = conn.execute(
                "SELECT COUNT(DISTINCT COALESCE(cluster_id, offer_id)) FROM listing_offer WHERE entity_id = ?",
                (entity_id,),
            ).fetchone()[0]
            max_price_row = conn.execute(
                "SELECT MAX(price_idr) FROM listing_offer WHERE entity_id = ?",
                (entity_id,),
            ).fetchone()
            max_price_idr = max_price_row[0] if max_price_row else None

            any_shared = any(c["is_shared_contact"] for c in linked_contacts)
            cur_role = str(ent["role_class"])
            cur_quality = str(ent["identity_quality"])
            cur_reasons = json.loads(ent["role_reasons_json"] or "[]")
            disqualifying_reasons = {
                "direct_owner_statement",
                "post_seeking_agent_not_authored_by_agent",
                "property_seeker_not_agent",
                "service_vendor_or_non_property",
                "outside_indonesia",
            }
            display_name = (ent["display_name"] or "").strip()

            # Multi-offer behavioral proof: >= 3 distinct property offers with >= 2 distinct listing titles,
            # non-shared personal contact, real author name, and zero direct-owner/vendor/seeker flags.
            if (
                cur_quality == "ambiguous"
                and cur_role == "unknown"
                and unique_offers >= 3
                and distinct_offer_titles >= 2
                and not any_shared
                and display_name
                and not is_likely_group_header(display_name)
                and not any(r in disqualifying_reasons for r in cur_reasons)
            ):
                cur_role = "agent"
                cur_quality = "verified"
                cur_reasons = _merge_list(cur_reasons, [f"multi_offer_behavioral_proof:{unique_offers}_offers"])
                conn.execute(
                    """
                    UPDATE entity
                    SET entity_type = 'individual', role_class = 'agent', identity_quality = 'verified',
                        role_reasons_json = ?, updated_at = ?
                    WHERE entity_id = ?
                    """,
                    (json.dumps(cur_reasons, ensure_ascii=False), now, entity_id),
                )
                conn.execute(
                    """
                    UPDATE OR IGNORE review_task
                    SET status = 'decided', decision = 'approve', reviewer = 'system:multi_offer_proof',
                        decision_note = ?, decided_at = ?
                    WHERE entity_id = ? AND reason_code = 'identity_verification_needed' AND status = 'pending'
                    """,
                    (f"Auto-verified via {unique_offers} distinct property offers.", now, entity_id),
                )
                conn.execute(
                    "DELETE FROM review_task WHERE entity_id = ? AND reason_code = 'identity_verification_needed' AND status = 'pending'",
                    (entity_id,),
                )

            match_verdicts: list[dict[str, Any]] = []
            for c in linked_contacts:
                if c["contact_type"] not in {"mobile_id", "landline_id"}:
                    continue
                if self.account_index:
                    verdict = self.account_index.match_contact(
                        contact_canonical=c["canonical_value"],
                        contact_sha256=c["sha256_fingerprint"],
                        is_shared_contact=c["is_shared_contact"],
                        identity_quality=cur_quality,
                    )
                else:
                    verdict = {
                        "match_status": "lookup_unavailable",
                        "match_method": "no_index_configured",
                        "index_version_id": None,
                        "scope_caveat": "No account index attached during processing.",
                    }
                conn.execute(
                    """
                    INSERT INTO account_match (
                        match_id, entity_id, contact_id, index_version_id,
                        match_status, match_method, scope_caveat, checked_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"mtc_{uuid.uuid4().hex[:12]}",
                        entity_id,
                        c["contact_id"],
                        verdict["index_version_id"],
                        verdict["match_status"],
                        verdict["match_method"],
                        verdict["scope_caveat"],
                        now,
                    ),
                )
                match_verdicts.append(verdict)

            # Active days computed ONLY from observations with usable published dates (PLAN Section 6.4).
            active_days_row = conn.execute(
                """
                SELECT COUNT(DISTINCT substr(po.published_at, 1, 10))
                FROM entity_contact_claim ecc
                JOIN post_observation po ON po.observation_id = ecc.evidence_observation_id
                WHERE ecc.entity_id = ?
                  AND po.published_at IS NOT NULL
                  AND po.date_precision IN ('exact', 'day', 'relative_approx')
                """,
                (entity_id,),
            ).fetchone()
            observed_active_days = active_days_row[0] if active_days_row and active_days_row[0] > 0 else None

            has_agency = (
                conn.execute("SELECT COUNT(*) FROM entity_agency_claim WHERE entity_id = ?", (entity_id,)).fetchone()[0]
                > 0
            )
            areas = json.loads(ent["service_areas_json"] or "[]")

            reasons: list[str] = []
            if cur_quality != "verified" or any_shared:
                tier = "HOLD_REVIEW"
                reasons.append(f"identity_quality={cur_quality}")
                if any_shared:
                    reasons.append("shared_business_contact_requires_review")
                need = "Hold until identity and contact ownership are confirmed."
            else:
                points = 0
                declared_listings = ent["declared_listing_count"] if "declared_listing_count" in ent.keys() else None
                effective_listings = max(int(unique_offers or 0), int(declared_listings or 0))
                if effective_listings >= 10:
                    points += 4
                    reasons.append(f"high_listing_portfolio:{effective_listings}_listings")
                elif effective_listings >= 3:
                    points += 3
                    reasons.append(f"active_inventory:{effective_listings}_listings")
                elif unique_offers >= 2:
                    points += 2
                    reasons.append(f"multi_offer_agent:{unique_offers}_unique_offers")
                elif observed_posts >= 1:
                    points += 1
                    reasons.append(f"observed_posts:{observed_posts}")

                if has_agency:
                    points += 2
                    reasons.append("agency_affiliation_observed")
                if areas:
                    points += 1
                    reasons.append(f"service_areas:{','.join(areas[:3])}")
                if max_price_idr and max_price_idr >= 500_000_000:
                    points += 2
                    reasons.append("mid_high_listing_ticket_ge_500m")
                if observed_active_days and observed_active_days >= 2:
                    points += 1
                    reasons.append(f"active_days:{observed_active_days}")

                if points >= 6:
                    tier = "P1_HIGH"
                    need = "Hypothesis: multi-listing exposure package + booster ads (uncalibrated rule)."
                elif points >= 3:
                    tier = "P2_MEDIUM"
                    need = "Hypothesis: starter agent listing subscription (uncalibrated rule)."
                else:
                    tier = "P3_LOW"
                    need = "Hypothesis: verify ongoing listing volume before pitching paid tier."

            conn.execute(
                """
                INSERT INTO commercial_assessment (
                    assessment_id, entity_id, priority_tier, priority_reasons_json,
                    suggested_product_need, observed_posts, unique_offers, estimated_clusters,
                    observed_active_days, max_price_idr, calibration_status, assessed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'uncalibrated_rules', ?)
                ON CONFLICT(entity_id) DO UPDATE SET
                    priority_tier = excluded.priority_tier,
                    priority_reasons_json = excluded.priority_reasons_json,
                    suggested_product_need = excluded.suggested_product_need,
                    observed_posts = excluded.observed_posts,
                    unique_offers = excluded.unique_offers,
                    estimated_clusters = excluded.estimated_clusters,
                    observed_active_days = excluded.observed_active_days,
                    max_price_idr = excluded.max_price_idr,
                    assessed_at = excluded.assessed_at
                """,
                (
                    f"asm_{uuid.uuid4().hex[:12]}",
                    entity_id,
                    tier,
                    json.dumps(reasons, ensure_ascii=False),
                    need,
                    observed_posts,
                    unique_offers,
                    estimated_clusters,
                    observed_active_days,
                    max_price_idr,
                    now,
                ),
            )

            if cur_quality in {"ambiguous", "provisional"} and cur_role != "vendor":
                conn.execute(
                    """
                    INSERT OR IGNORE INTO review_task (
                        review_id, entity_id, reason_code, reason_detail, status, created_at
                    ) VALUES (?, ?, 'identity_verification_needed', ?, 'pending', ?)
                    """,
                    (
                        f"rev_{uuid.uuid4().hex[:12]}",
                        entity_id,
                        f"Role={cur_role}, quality={cur_quality}; verify agent role.",
                        now,
                    ),
                )

        return {
            "entity_id": entity_id,
            "priority_tier": tier,
            "matches": match_verdicts,
        }

    def ingest_extracted_post(
        self,
        *,
        platform: str,
        source_id: str | None,
        job_id: str | None,
        post_url: str,
        author_platform_id: str,
        author_name: str,
        text: str,
        links: list[Any],
        published_at_raw: str,
        discovery_city: str,
        blob_id: str | None,
        adapter_version: str,
        profile_url: str = "",
        declared_listing_count: int | None = None,
    ) -> dict[str, Any]:
        """Full deterministic resolution pipeline for one observed post."""
        observed_at = utc_iso()
        platform_post_id = extract_platform_post_id(platform, post_url, text)
        content_sha256 = hashlib.sha256((text or "").encode("utf-8")).hexdigest()
        published_at, pub_raw, date_prec = parse_observed_date(published_at_raw)

        _, obs_id, obs_created = self.db.record_post_observation(
            platform=platform,
            platform_post_id=platform_post_id,
            source_id=source_id,
            canonical_url=post_url,
            author_platform_id=author_platform_id,
            author_name_observed=author_name,
            job_id=job_id,
            observed_at=observed_at,
            published_at=published_at,
            published_at_raw=pub_raw,
            date_precision=date_prec,
            content_sha256=content_sha256,
            excerpt=(text or "")[:1500],
            blob_id=blob_id,
            adapter_version=adapter_version,
        )

        contacts = extract_contacts_from_text_and_links(text, links)
        if not contacts:
            return {"observation_id": obs_id, "created": obs_created, "contacts_found": 0, "entity_id": None}

        verdict = classify_business_role(author_name, text)
        signals = extract_property_signals(text)

        entity_id = self._find_or_create_entity(
            platform=platform,
            author_platform_id=author_platform_id,
            author_name=author_name,
            profile_url=profile_url,
            declared_listing_count=declared_listing_count,
            role_verdict=verdict,
            service_areas=signals["service_areas"],
            discovery_city=discovery_city,
            observation_id=obs_id,
        )
        linked = self._link_contacts(
            entity_id=entity_id,
            contacts=contacts,
            observation_id=obs_id,
            role_class=verdict["role_class"],
        )
        self._link_agency_and_offer(
            entity_id=entity_id,
            observation_id=obs_id,
            signals=signals,
            observed_at=observed_at,
        )
        assessment = self._run_account_match_and_assess(entity_id, linked)
        return {
            "observation_id": obs_id,
            "created": obs_created,
            "contacts_found": len(linked),
            "entity_id": entity_id,
            "role_class": verdict["role_class"],
            "identity_quality": verdict["identity_quality"],
            "assessment": assessment,
        }

    def apply_review_decision(
        self,
        *,
        review_id: str,
        decision: str,
        reviewer: str,
        note: str = "",
        merge_target_entity_id: str | None = None,
    ) -> dict[str, Any]:
        """Record a reversible human review decision without deleting raw evidence."""
        allowed = {"approve", "reject", "needs_evidence", "mark_shared_contact", "merge_entity"}
        if decision not in allowed:
            raise ValueError(f"Unsupported review decision '{decision}'. Allowed: {sorted(allowed)}")

        now = utc_iso()
        with self.db.connect(immediate=True) as conn:
            row = conn.execute("SELECT * FROM review_task WHERE review_id = ?", (review_id,)).fetchone()
            if not row:
                raise ValueError(f"Review task not found: {review_id}")
            entity_id = str(row["entity_id"])

            if decision == "approve":
                conn.execute(
                    "UPDATE entity SET role_class = CASE WHEN role_class = 'unknown' THEN 'agent' ELSE role_class END, identity_quality = 'verified', updated_at = ? WHERE entity_id = ?",
                    (now, entity_id),
                )
            elif decision == "reject":
                conn.execute(
                    "UPDATE entity SET identity_quality = 'rejected', updated_at = ? WHERE entity_id = ?",
                    (now, entity_id),
                )
            elif decision == "mark_shared_contact":
                conn.execute(
                    """
                    UPDATE contact_point
                    SET is_shared_contact = 1
                    WHERE contact_id IN (SELECT contact_id FROM entity_contact_claim WHERE entity_id = ?)
                    """,
                    (entity_id,),
                )
            elif decision == "merge_entity":
                if not merge_target_entity_id or merge_target_entity_id == entity_id:
                    raise ValueError("merge_target_entity_id must be a distinct entity_id.")
                conn.execute(
                    "UPDATE entity SET merged_into_entity_id = ?, updated_at = ? WHERE entity_id = ?",
                    (merge_target_entity_id, now, entity_id),
                )

            conn.execute(
                """
                UPDATE review_task
                SET status = 'decided', decision = ?, reviewer = ?, decision_note = ?, decided_at = ?
                WHERE review_id = ?
                """,
                (decision, reviewer, note, now, review_id),
            )

        self.db.log_audit(
            actor=reviewer,
            action=f"review_{decision}",
            target_type="entity",
            target_id=entity_id,
            detail={"review_id": review_id, "note": note, "merge_target": merge_target_entity_id},
        )
        return {"review_id": review_id, "entity_id": entity_id, "decision": decision}

    def reclassify_all_entities(self) -> dict[str, int]:
        """Re-evaluate all stored entities across all their post observations using current classifier rules."""
        now = utc_iso()
        stats = {
            "entities_evaluated": 0,
            "promoted_verified": 0,
            "rejected": 0,
            "kept_ambiguous": 0,
            "skipped_human_reviewed": 0,
        }

        with self.db.connect() as conn:
            entities = conn.execute(
                "SELECT * FROM entity WHERE merged_into_entity_id IS NULL"
            ).fetchall()

        quality_rank = {"rejected": 0, "ambiguous": 1, "provisional": 2, "verified": 3}

        for ent in entities:
            eid = str(ent["entity_id"])
            with self.db.connect() as conn:
                human_decided = conn.execute(
                    """
                    SELECT COUNT(*) FROM review_task
                    WHERE entity_id = ? AND status = 'decided'
                      AND reviewer NOT LIKE 'system:%'
                    """,
                    (eid,),
                ).fetchone()[0]
                if human_decided:
                    stats["skipped_human_reviewed"] += 1
                    continue

                obs_rows = conn.execute(
                    """
                    SELECT DISTINCT po.observation_id, sp.author_name_observed, po.excerpt
                    FROM entity_contact_claim ecc
                    JOIN post_observation po ON po.observation_id = ecc.evidence_observation_id
                    JOIN source_post sp ON sp.source_post_id = po.source_post_id
                    WHERE ecc.entity_id = ? AND ecc.status != 'revoked'
                    """,
                    (eid,),
                ).fetchall()
                contact_rows = conn.execute(
                    """
                    SELECT DISTINCT cp.contact_id, cp.contact_type, cp.canonical_value,
                                    cp.sha256_fingerprint, cp.is_shared_contact
                    FROM entity_contact_claim ecc
                    JOIN contact_point cp ON cp.contact_id = ecc.contact_id
                    WHERE ecc.entity_id = ? AND ecc.status != 'revoked'
                    """,
                    (eid,),
                ).fetchall()

            if not obs_rows:
                continue

            stats["entities_evaluated"] += 1
            best_role = "unknown"
            best_quality = "rejected"
            all_reasons: list[str] = []
            saw_hard_disqualifier = False
            saw_verified_agent = False

            for obs in obs_rows:
                author = (obs["author_name_observed"] or ent["display_name"] or "").strip()
                text = obs["excerpt"] or ""
                verdict = classify_business_role(author, text)
                all_reasons = _merge_list(all_reasons, verdict["reasons"])
                if verdict["identity_quality"] == "verified" and verdict["role_class"] == "agent":
                    saw_verified_agent = True
                if verdict["role_class"] in {"vendor", "direct_owner"} or "property_seeker_not_agent" in verdict["reasons"]:
                    saw_hard_disqualifier = True
                    if not saw_verified_agent:
                        best_role = verdict["role_class"]
                        best_quality = verdict["identity_quality"]
                if not saw_hard_disqualifier or saw_verified_agent:
                    if quality_rank.get(verdict["identity_quality"], 0) > quality_rank.get(best_quality, 0):
                        best_quality = verdict["identity_quality"]
                        best_role = verdict["role_class"]
                    elif best_role == "unknown" and verdict["role_class"] != "unknown":
                        best_role = verdict["role_class"]

            if saw_verified_agent:
                best_role = "agent"
                best_quality = "verified"

            entity_type = (
                "agency_office"
                if best_role == "agency_office"
                else "individual"
                if best_role in {"agent", "developer_inhouse", "direct_owner"}
                else "unresolved"
            )

            with self.db.connect(immediate=True) as conn:
                conn.execute(
                    """
                    UPDATE entity
                    SET entity_type = ?, role_class = ?, identity_quality = ?, role_reasons_json = ?, updated_at = ?
                    WHERE entity_id = ?
                    """,
                    (entity_type, best_role, best_quality, json.dumps(all_reasons, ensure_ascii=False), now, eid),
                )
                if best_quality in {"verified", "rejected"}:
                    dec = "approve" if best_quality == "verified" else "reject"
                    conn.execute(
                        """
                        UPDATE OR IGNORE review_task
                        SET status = 'decided', decision = ?, reviewer = 'system:reclassify',
                            decision_note = ?, decided_at = ?
                        WHERE entity_id = ? AND reason_code = 'identity_verification_needed' AND status = 'pending'
                        """,
                        (dec, f"Reclassified to {best_role}/{best_quality}", now, eid),
                    )
                    conn.execute(
                        "DELETE FROM review_task WHERE entity_id = ? AND reason_code = 'identity_verification_needed' AND status = 'pending'",
                        (eid,),
                    )

            linked_contacts = [
                {
                    "contact_id": str(c["contact_id"]),
                    "contact_type": str(c["contact_type"]),
                    "canonical_value": str(c["canonical_value"]),
                    "sha256_fingerprint": str(c["sha256_fingerprint"]),
                    "is_shared_contact": bool(c["is_shared_contact"]),
                }
                for c in contact_rows
            ]
            self._run_account_match_and_assess(eid, linked_contacts)

            with self.db.connect() as conn:
                final_q = conn.execute("SELECT identity_quality FROM entity WHERE entity_id = ?", (eid,)).fetchone()["identity_quality"]
            if final_q == "verified":
                stats["promoted_verified"] += 1
            elif final_q == "rejected":
                stats["rejected"] += 1
            else:
                stats["kept_ambiguous"] += 1

        self.db.log_audit(
            actor="system:reclassify",
            action="reclassify_all_entities",
            target_type="database",
            target_id="all_entities",
            detail=stats,
        )
        return stats
