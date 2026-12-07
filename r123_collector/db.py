from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator


class StaleLeaseError(RuntimeError):
    """Raised when a worker attempts to commit or heartbeat with a revoked/expired lease."""


class TabReservationConflictError(RuntimeError):
    """Raised when another worker/job already holds the active reservation for a browser tab."""


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(dt: datetime | None = None) -> str:
    return (dt or utc_now()).isoformat(timespec="seconds")


def compute_job_key(payload: dict[str, Any]) -> tuple[str, str]:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return digest, canonical


class CollectorDB:
    """Transactional SQLite WAL store enforcing PLAN.md leasing, fencing, outbox, and entity invariants."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.init_db()

    @contextmanager
    def connect(self, immediate: bool = False) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=30.0,
            isolation_level=None if immediate else "",
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout=15000;")
            conn.execute("PRAGMA foreign_keys=ON;")
            if immediate:
                conn.execute("BEGIN IMMEDIATE;")
            yield conn
            if immediate:
                conn.execute("COMMIT;")
            else:
                conn.commit()
        except Exception:
            try:
                if immediate:
                    conn.execute("ROLLBACK;")
                else:
                    conn.rollback()
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def init_db(self) -> None:
        with self.connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS runtime_control (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS source_policy (
                    policy_id TEXT PRIMARY KEY,
                    platform TEXT NOT NULL,
                    access_class TEXT NOT NULL,
                    status TEXT NOT NULL,
                    reviewer TEXT DEFAULT '',
                    retention_days INTEGER NOT NULL DEFAULT 180,
                    notes TEXT DEFAULT '',
                    effective_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS source (
                    source_id TEXT PRIMARY KEY,
                    platform TEXT NOT NULL,
                    canonical_source_id TEXT NOT NULL,
                    canonical_url TEXT NOT NULL,
                    source_type TEXT NOT NULL,
                    title TEXT DEFAULT '',
                    region TEXT DEFAULT '',
                    policy_id TEXT REFERENCES source_policy(policy_id),
                    health_status TEXT NOT NULL DEFAULT 'healthy',
                    discovery_depth INTEGER NOT NULL DEFAULT 0,
                    parent_source_id TEXT,
                    discovery_reason TEXT DEFAULT '',
                    cooldown_until TEXT,
                    last_observed_at TEXT,
                    created_at TEXT NOT NULL,
                    UNIQUE (platform, canonical_source_id)
                );

                CREATE TABLE IF NOT EXISTS crawl_job (
                    job_id TEXT PRIMARY KEY,
                    job_key TEXT NOT NULL UNIQUE,
                    job_key_payload TEXT NOT NULL,
                    source_id TEXT REFERENCES source(source_id),
                    platform TEXT NOT NULL,
                    job_type TEXT NOT NULL,
                    status TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 20,
                    available_at TEXT NOT NULL,
                    worker_id TEXT,
                    lease_generation INTEGER NOT NULL DEFAULT 0,
                    lease_expires_at TEXT,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL DEFAULT 3,
                    checkpoint_json TEXT NOT NULL DEFAULT '{}',
                    last_error TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_crawl_job_claim
                    ON crawl_job (status, priority DESC, available_at ASC, job_id ASC);

                CREATE TABLE IF NOT EXISTS job_attempt (
                    attempt_id TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL REFERENCES crawl_job(job_id),
                    worker_id TEXT NOT NULL,
                    lease_generation INTEGER NOT NULL,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    outcome TEXT,
                    error_class TEXT DEFAULT '',
                    error_detail TEXT DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS browser_reservation (
                    reservation_id TEXT PRIMARY KEY,
                    broker_id TEXT NOT NULL,
                    tab_id TEXT NOT NULL,
                    job_id TEXT NOT NULL REFERENCES crawl_job(job_id),
                    worker_id TEXT NOT NULL,
                    lease_generation INTEGER NOT NULL,
                    expected_url TEXT NOT NULL,
                    reserved_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    released_at TEXT
                );

                CREATE TABLE IF NOT EXISTS evidence_blob (
                    blob_id TEXT PRIMARY KEY,
                    sha256 TEXT NOT NULL UNIQUE,
                    rel_path TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    retention_class TEXT NOT NULL DEFAULT 'business_excerpt_180d',
                    verified INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS source_post (
                    source_post_id TEXT PRIMARY KEY,
                    platform TEXT NOT NULL,
                    platform_post_id TEXT NOT NULL,
                    source_id TEXT REFERENCES source(source_id),
                    canonical_url TEXT NOT NULL,
                    author_platform_id TEXT DEFAULT '',
                    author_name_observed TEXT DEFAULT '',
                    first_seen_at TEXT NOT NULL,
                    UNIQUE (platform, platform_post_id)
                );

                CREATE TABLE IF NOT EXISTS post_observation (
                    observation_id TEXT PRIMARY KEY,
                    source_post_id TEXT NOT NULL REFERENCES source_post(source_post_id),
                    job_id TEXT REFERENCES crawl_job(job_id),
                    observed_at TEXT NOT NULL,
                    published_at TEXT,
                    published_at_raw TEXT DEFAULT '',
                    date_precision TEXT NOT NULL DEFAULT 'unknown',
                    content_sha256 TEXT NOT NULL,
                    excerpt TEXT NOT NULL,
                    blob_id TEXT REFERENCES evidence_blob(blob_id),
                    adapter_version TEXT NOT NULL,
                    UNIQUE (source_post_id, content_sha256, adapter_version)
                );

                CREATE TABLE IF NOT EXISTS entity (
                    entity_id TEXT PRIMARY KEY,
                    entity_type TEXT NOT NULL DEFAULT 'unresolved',
                    display_name TEXT DEFAULT '',
                    role_class TEXT NOT NULL DEFAULT 'unknown',
                    role_reasons_json TEXT NOT NULL DEFAULT '[]',
                    identity_quality TEXT NOT NULL DEFAULT 'provisional',
                    service_areas_json TEXT NOT NULL DEFAULT '[]',
                    discovery_cities_json TEXT NOT NULL DEFAULT '[]',
                    merged_into_entity_id TEXT REFERENCES entity(entity_id),
                    declared_listing_count INTEGER,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS entity_alias (
                    alias_id TEXT PRIMARY KEY,
                    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
                    alias_type TEXT NOT NULL,
                    alias_value TEXT NOT NULL,
                    evidence_observation_id TEXT REFERENCES post_observation(observation_id),
                    created_at TEXT NOT NULL,
                    UNIQUE (entity_id, alias_type, alias_value)
                );

                CREATE TABLE IF NOT EXISTS contact_point (
                    contact_id TEXT PRIMARY KEY,
                    contact_type TEXT NOT NULL,
                    canonical_value TEXT NOT NULL,
                    raw_value TEXT NOT NULL,
                    norm_version TEXT NOT NULL,
                    sha256_fingerprint TEXT NOT NULL,
                    is_shared_contact INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    UNIQUE (contact_type, canonical_value, norm_version)
                );

                CREATE TABLE IF NOT EXISTS entity_contact_claim (
                    claim_id TEXT PRIMARY KEY,
                    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
                    contact_id TEXT NOT NULL REFERENCES contact_point(contact_id),
                    ownership_type TEXT NOT NULL DEFAULT 'unknown',
                    confidence REAL NOT NULL DEFAULT 0.5,
                    evidence_observation_id TEXT REFERENCES post_observation(observation_id),
                    status TEXT NOT NULL DEFAULT 'active',
                    observed_at TEXT NOT NULL,
                    UNIQUE (entity_id, contact_id, evidence_observation_id)
                );

                CREATE TABLE IF NOT EXISTS agency (
                    agency_id TEXT PRIMARY KEY,
                    network_name TEXT NOT NULL,
                    branch_name TEXT NOT NULL DEFAULT '',
                    location TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    UNIQUE (network_name, branch_name)
                );

                CREATE TABLE IF NOT EXISTS entity_agency_claim (
                    claim_id TEXT PRIMARY KEY,
                    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
                    agency_id TEXT NOT NULL REFERENCES agency(agency_id),
                    role_label TEXT DEFAULT '',
                    evidence_observation_id TEXT REFERENCES post_observation(observation_id),
                    observed_at TEXT NOT NULL,
                    UNIQUE (entity_id, agency_id)
                );

                CREATE TABLE IF NOT EXISTS property_cluster (
                    cluster_id TEXT PRIMARY KEY,
                    cluster_key TEXT NOT NULL UNIQUE,
                    city TEXT DEFAULT '',
                    property_type TEXT DEFAULT '',
                    specs_summary TEXT DEFAULT '',
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS listing_offer (
                    offer_id TEXT PRIMARY KEY,
                    offer_key TEXT NOT NULL UNIQUE,
                    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
                    observation_id TEXT NOT NULL REFERENCES post_observation(observation_id),
                    property_type TEXT DEFAULT '',
                    transaction_type TEXT DEFAULT '',
                    market_segment TEXT DEFAULT '',
                    city TEXT DEFAULT '',
                    price_idr INTEGER,
                    price_raw TEXT DEFAULT '',
                    land_area_m2 INTEGER,
                    building_area_m2 INTEGER,
                    bedrooms INTEGER,
                    certificate TEXT DEFAULT '',
                    title_excerpt TEXT DEFAULT '',
                    cluster_id TEXT REFERENCES property_cluster(cluster_id),
                    observed_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS account_index_version (
                    version_id TEXT PRIMARY KEY,
                    source_name TEXT NOT NULL,
                    checked_at TEXT NOT NULL,
                    loaded_at TEXT NOT NULL,
                    distinct_hashes INTEGER NOT NULL,
                    sha256_checksum TEXT NOT NULL,
                    norm_version TEXT NOT NULL,
                    scope_label TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS account_match (
                    match_id TEXT PRIMARY KEY,
                    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
                    contact_id TEXT REFERENCES contact_point(contact_id),
                    index_version_id TEXT REFERENCES account_index_version(version_id),
                    match_status TEXT NOT NULL,
                    match_method TEXT NOT NULL,
                    scope_caveat TEXT NOT NULL,
                    checked_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_account_match_entity
                    ON account_match (entity_id, checked_at DESC);

                CREATE INDEX IF NOT EXISTS idx_account_match_contact
                    ON account_match (contact_id, checked_at DESC);

                CREATE INDEX IF NOT EXISTS idx_ecc_contact
                    ON entity_contact_claim (contact_id, status);

                CREATE INDEX IF NOT EXISTS idx_ecc_entity
                    ON entity_contact_claim (entity_id, status);

                CREATE INDEX IF NOT EXISTS idx_listing_offer_entity
                    ON listing_offer (entity_id);

                CREATE INDEX IF NOT EXISTS idx_entity_alias_entity_type
                    ON entity_alias (entity_id, alias_type);

                CREATE TABLE IF NOT EXISTS commercial_assessment (
                    assessment_id TEXT PRIMARY KEY,
                    entity_id TEXT NOT NULL UNIQUE REFERENCES entity(entity_id),
                    priority_tier TEXT NOT NULL,
                    priority_reasons_json TEXT NOT NULL,
                    suggested_product_need TEXT NOT NULL,
                    observed_posts INTEGER NOT NULL DEFAULT 0,
                    unique_offers INTEGER NOT NULL DEFAULT 0,
                    estimated_clusters INTEGER NOT NULL DEFAULT 0,
                    observed_active_days INTEGER,
                    max_price_idr INTEGER,
                    calibration_status TEXT NOT NULL DEFAULT 'uncalibrated_rules',
                    assessed_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS review_task (
                    review_id TEXT PRIMARY KEY,
                    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
                    reason_code TEXT NOT NULL,
                    reason_detail TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    decision TEXT DEFAULT '',
                    reviewer TEXT DEFAULT '',
                    decision_note TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    decided_at TEXT,
                    UNIQUE (entity_id, reason_code, status)
                );

                CREATE TABLE IF NOT EXISTS suppression (
                    suppression_id TEXT PRIMARY KEY,
                    contact_canonical TEXT UNIQUE,
                    entity_id TEXT REFERENCES entity(entity_id),
                    reason TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS handoff_batch (
                    batch_id TEXT PRIMARY KEY,
                    campaign TEXT NOT NULL,
                    index_version_id TEXT REFERENCES account_index_version(version_id),
                    pipeline_version TEXT NOT NULL,
                    ready_count INTEGER NOT NULL DEFAULT 0,
                    review_count INTEGER NOT NULL DEFAULT 0,
                    manifest_sha256 TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS handoff_item (
                    handoff_item_id TEXT PRIMARY KEY,
                    batch_id TEXT NOT NULL REFERENCES handoff_batch(batch_id),
                    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
                    campaign TEXT NOT NULL,
                    policy_period TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'exported',
                    created_at TEXT NOT NULL,
                    UNIQUE (entity_id, campaign, policy_period)
                );

                CREATE TABLE IF NOT EXISTS outbox_event (
                    event_id TEXT PRIMARY KEY,
                    event_key TEXT NOT NULL UNIQUE,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    created_at TEXT NOT NULL,
                    dispatched_at TEXT
                );

                CREATE TABLE IF NOT EXISTS audit_event (
                    audit_id TEXT PRIMARY KEY,
                    actor TEXT NOT NULL,
                    action TEXT NOT NULL,
                    target_type TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    detail_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS super_confident_audit (
                    phone_canonical TEXT PRIMARY KEY,
                    entity_names TEXT DEFAULT '',
                    email TEXT DEFAULT '',
                    agency_network TEXT DEFAULT '',
                    agency_branch TEXT DEFAULT '',
                    service_areas TEXT DEFAULT '',
                    total_listings INTEGER NOT NULL DEFAULT 0,
                    source_channel TEXT DEFAULT '',
                    profile_url TEXT DEFAULT '',
                    sample_post_url TEXT DEFAULT '',
                    master_r123_category TEXT NOT NULL,
                    r123_master_proof TEXT NOT NULL,
                    ai_verdict TEXT NOT NULL,
                    is_genuine_property_agent INTEGER NOT NULL DEFAULT 0,
                    buy_likelihood_score INTEGER NOT NULL DEFAULT 0,
                    evidence_proof TEXT NOT NULL,
                    rejection_reason TEXT DEFAULT '',
                    audited_by TEXT NOT NULL,
                    audited_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_sca_verdict
                    ON super_confident_audit (ai_verdict, total_listings DESC);
                """
            )
            # Safe idempotent migration for existing databases
            ent_cols = {r[1] for r in conn.execute("PRAGMA table_info(entity)").fetchall()}
            if "declared_listing_count" not in ent_cols:
                conn.execute("ALTER TABLE entity ADD COLUMN declared_listing_count INTEGER")
            self._ensure_default_policies(conn)

    def _ensure_default_policies(self, conn: sqlite3.Connection) -> None:
        now = utc_iso()
        defaults = [
            (
                "policy_facebook_operator_session",
                "facebook",
                "operator_authorized_session",
                "approved",
                "operator",
                180,
                "Single-session operator-authorized collection; no bypass, no multi-account rotation.",
                now,
            ),
            (
                "policy_public_agency_web",
                "agency_web",
                "public_business_directory",
                "approved",
                "operator",
                180,
                "Public brokerage/agency team directory pages.",
                now,
            ),
            (
                "policy_unapproved_default",
                "unknown",
                "unreviewed",
                "pending_review",
                "",
                30,
                "Held until source review completes.",
                now,
            ),
        ]
        conn.executemany(
            """
            INSERT OR IGNORE INTO source_policy (
                policy_id, platform, access_class, status, reviewer, retention_days, notes, effective_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            defaults,
        )

    def log_audit(
        self,
        actor: str,
        action: str,
        target_type: str,
        target_id: str,
        detail: dict[str, Any] | None = None,
    ) -> None:
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO audit_event (audit_id, actor, action, target_type, target_id, detail_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"aud_{uuid.uuid4().hex[:12]}",
                    actor,
                    action,
                    target_type,
                    target_id,
                    json.dumps(detail or {}, ensure_ascii=False, default=str),
                    utc_iso(),
                ),
            )

    def set_global_pause(self, paused: bool, reason: str = "") -> None:
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO runtime_control (key, value, updated_at)
                VALUES ('global_pause', ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (json.dumps({"paused": paused, "reason": reason}), utc_iso()),
            )

    def is_globally_paused(self) -> tuple[bool, str]:
        with self.connect() as conn:
            row = conn.execute("SELECT value FROM runtime_control WHERE key = 'global_pause'").fetchone()
        if not row:
            return False, ""
        data = json.loads(row["value"])
        return bool(data.get("paused")), str(data.get("reason", ""))

    def upsert_source(
        self,
        *,
        platform: str,
        canonical_source_id: str,
        canonical_url: str,
        source_type: str,
        title: str = "",
        region: str = "",
        policy_id: str | None = None,
        discovery_depth: int = 0,
        parent_source_id: str | None = None,
        discovery_reason: str = "",
    ) -> dict[str, Any]:
        default_policy = (
            "policy_facebook_operator_session"
            if platform == "facebook"
            else "policy_public_agency_web"
            if platform == "agency_web"
            else "policy_unapproved_default"
        )
        eff_policy = policy_id or default_policy
        source_id = f"src_{hashlib.sha256(f'{platform}:{canonical_source_id}'.encode()).hexdigest()[:14]}"
        now = utc_iso()
        with self.connect(immediate=True) as conn:
            conn.execute(
                """
                INSERT INTO source (
                    source_id, platform, canonical_source_id, canonical_url, source_type,
                    title, region, policy_id, discovery_depth, parent_source_id, discovery_reason, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(platform, canonical_source_id) DO UPDATE SET
                    title = CASE WHEN excluded.title != '' THEN excluded.title ELSE source.title END,
                    region = CASE WHEN excluded.region != '' THEN excluded.region ELSE source.region END
                """,
                (
                    source_id,
                    platform,
                    canonical_source_id,
                    canonical_url,
                    source_type,
                    title,
                    region,
                    eff_policy,
                    discovery_depth,
                    parent_source_id,
                    discovery_reason,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM source WHERE platform = ? AND canonical_source_id = ?",
                (platform, canonical_source_id),
            ).fetchone()
        return dict(row)

    def get_source(self, source_id: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                """
                SELECT s.*, p.status AS policy_status, p.access_class
                FROM source s
                LEFT JOIN source_policy p ON p.policy_id = s.policy_id
                WHERE s.source_id = ?
                """,
                (source_id,),
            ).fetchone()
        return dict(row) if row else None

    def set_source_health(self, source_id: str, health_status: str) -> None:
        with self.connect() as conn:
            conn.execute(
                "UPDATE source SET health_status = ?, last_observed_at = ? WHERE source_id = ?",
                (health_status, utc_iso(), source_id),
            )

    def enqueue_job(
        self,
        *,
        source_id: str | None,
        platform: str,
        canonical_source_id: str,
        job_type: str,
        window_key: str,
        cursor: str = "",
        adapter_version: str = "v1",
        priority: int = 20,
        max_attempts: int = 3,
        extra_checkpoint: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Idempotently enqueue a crawl or analysis job using a deterministic canonical job_key."""
        key_payload = {
            "platform": platform,
            "canonical_source_id": canonical_source_id,
            "job_type": job_type,
            "window_key": window_key,
            "cursor": cursor,
            "adapter_version": adapter_version,
        }
        job_key, payload_str = compute_job_key(key_payload)
        job_id = f"job_{job_key[:14]}"
        now = utc_iso()

        with self.connect(immediate=True) as conn:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO crawl_job (
                    job_id, job_key, job_key_payload, source_id, platform, job_type,
                    status, priority, available_at, max_attempts, checkpoint_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    job_key,
                    payload_str,
                    source_id,
                    platform,
                    job_type,
                    priority,
                    now,
                    max_attempts,
                    json.dumps(extra_checkpoint or {}, ensure_ascii=False),
                    now,
                    now,
                ),
            )
            created = cur.rowcount == 1
            row = conn.execute("SELECT * FROM crawl_job WHERE job_key = ?", (job_key,)).fetchone()
        return dict(row), created

    def claim_next_job(
        self,
        worker_id: str,
        *,
        lease_seconds: int = 180,
        job_types: list[str] | None = None,
        platforms: list[str] | None = None,
    ) -> dict[str, Any] | None:
        """Atomically lease one eligible job, bumping lease_generation for fencing."""
        now = utc_now()
        now_iso = utc_iso(now)
        expires_iso = utc_iso(now + timedelta(seconds=lease_seconds))

        clauses = ["status IN ('queued', 'retry_wait')", "available_at <= ?"]
        params: list[Any] = [now_iso]
        if job_types:
            placeholders = ",".join("?" for _ in job_types)
            clauses.append(f"job_type IN ({placeholders})")
            params.extend(job_types)
        if platforms:
            placeholders = ",".join("?" for _ in platforms)
            clauses.append(f"platform IN ({placeholders})")
            params.extend(platforms)

        where_sql = " AND ".join(clauses)

        with self.connect(immediate=True) as conn:
            row = conn.execute(
                f"""
                SELECT * FROM crawl_job
                WHERE {where_sql}
                ORDER BY priority DESC, available_at ASC, job_id ASC
                LIMIT 1
                """,
                params,
            ).fetchone()
            if not row:
                return None

            new_gen = int(row["lease_generation"]) + 1
            new_attempts = int(row["attempt_count"]) + 1
            conn.execute(
                """
                UPDATE crawl_job
                SET status = 'leased',
                    worker_id = ?,
                    lease_generation = ?,
                    lease_expires_at = ?,
                    attempt_count = ?,
                    updated_at = ?
                WHERE job_id = ? AND status IN ('queued', 'retry_wait') AND lease_generation = ?
                """,
                (worker_id, new_gen, expires_iso, new_attempts, now_iso, row["job_id"], row["lease_generation"]),
            )
            conn.execute(
                """
                INSERT INTO job_attempt (attempt_id, job_id, worker_id, lease_generation, started_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (f"att_{uuid.uuid4().hex[:12]}", row["job_id"], worker_id, new_gen, now_iso),
            )
            updated = conn.execute("SELECT * FROM crawl_job WHERE job_id = ?", (row["job_id"],)).fetchone()
        return dict(updated)

    def heartbeat_job(
        self,
        job_id: str,
        worker_id: str,
        lease_generation: int,
        *,
        lease_seconds: int = 180,
        checkpoint: dict[str, Any] | None = None,
    ) -> bool:
        """Renew lease only if worker still owns the current lease_generation and lease is unexpired."""
        now = utc_now()
        now_iso = utc_iso(now)
        new_expiry = utc_iso(now + timedelta(seconds=lease_seconds))

        with self.connect(immediate=True) as conn:
            if checkpoint is not None:
                cur = conn.execute(
                    """
                    UPDATE crawl_job
                    SET lease_expires_at = ?, checkpoint_json = ?, updated_at = ?
                    WHERE job_id = ?
                      AND status = 'leased'
                      AND worker_id = ?
                      AND lease_generation = ?
                      AND lease_expires_at > ?
                    """,
                    (
                        new_expiry,
                        json.dumps(checkpoint, ensure_ascii=False),
                        now_iso,
                        job_id,
                        worker_id,
                        lease_generation,
                        now_iso,
                    ),
                )
            else:
                cur = conn.execute(
                    """
                    UPDATE crawl_job
                    SET lease_expires_at = ?, updated_at = ?
                    WHERE job_id = ?
                      AND status = 'leased'
                      AND worker_id = ?
                      AND lease_generation = ?
                      AND lease_expires_at > ?
                    """,
                    (new_expiry, now_iso, job_id, worker_id, lease_generation, now_iso),
                )
        return cur.rowcount == 1

    def complete_job(
        self,
        *,
        job_id: str,
        worker_id: str,
        lease_generation: int,
        checkpoint: dict[str, Any],
        outbox_events: list[dict[str, Any]] | None = None,
    ) -> None:
        """Atomically verify fencing token, commit outbox events, and mark job succeeded."""
        now_iso = utc_iso()
        with self.connect(immediate=True) as conn:
            cur = conn.execute(
                """
                UPDATE crawl_job
                SET status = 'succeeded',
                    checkpoint_json = ?,
                    lease_expires_at = NULL,
                    last_error = '',
                    updated_at = ?
                WHERE job_id = ?
                  AND status = 'leased'
                  AND worker_id = ?
                  AND lease_generation = ?
                  AND lease_expires_at > ?
                """,
                (
                    json.dumps(checkpoint, ensure_ascii=False),
                    now_iso,
                    job_id,
                    worker_id,
                    lease_generation,
                    now_iso,
                ),
            )
            if cur.rowcount != 1:
                raise StaleLeaseError(
                    f"Rejected stale commit for job={job_id} worker={worker_id} gen={lease_generation}"
                )

            conn.execute(
                """
                UPDATE job_attempt
                SET finished_at = ?, outcome = 'succeeded'
                WHERE job_id = ? AND worker_id = ? AND lease_generation = ? AND finished_at IS NULL
                """,
                (now_iso, job_id, worker_id, lease_generation),
            )

            for ev in outbox_events or []:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO outbox_event (event_id, event_key, event_type, payload_json, status, created_at)
                    VALUES (?, ?, ?, ?, 'pending', ?)
                    """,
                    (
                        f"out_{uuid.uuid4().hex[:12]}",
                        ev["event_key"],
                        ev["event_type"],
                        json.dumps(ev["payload"], ensure_ascii=False, default=str),
                        now_iso,
                    ),
                )

    def fail_or_pause_job(
        self,
        *,
        job_id: str,
        worker_id: str,
        lease_generation: int,
        new_status: str,
        error_class: str,
        error_detail: str,
        retry_delay_seconds: int = 30,
        checkpoint: dict[str, Any] | None = None,
    ) -> bool:
        """Transition a leased job to retry_wait, paused_*, or failed_terminal with fencing."""
        now = utc_now()
        now_iso = utc_iso(now)
        avail_iso = utc_iso(now + timedelta(seconds=retry_delay_seconds)) if new_status == "retry_wait" else now_iso

        with self.connect(immediate=True) as conn:
            row = conn.execute(
                """
                SELECT attempt_count, max_attempts, checkpoint_json
                FROM crawl_job
                WHERE job_id = ? AND status = 'leased' AND worker_id = ? AND lease_generation = ?
                """,
                (job_id, worker_id, lease_generation),
            ).fetchone()
            if not row:
                return False

            eff_status = new_status
            if new_status == "retry_wait" and int(row["attempt_count"]) >= int(row["max_attempts"]):
                eff_status = "failed_terminal"

            cp_str = (
                json.dumps(checkpoint, ensure_ascii=False)
                if checkpoint is not None
                else row["checkpoint_json"]
            )
            conn.execute(
                """
                UPDATE crawl_job
                SET status = ?, available_at = ?, lease_expires_at = NULL,
                    checkpoint_json = ?, last_error = ?, updated_at = ?
                WHERE job_id = ? AND worker_id = ? AND lease_generation = ?
                """,
                (
                    eff_status,
                    avail_iso,
                    cp_str,
                    f"{error_class}: {error_detail}"[:1000],
                    now_iso,
                    job_id,
                    worker_id,
                    lease_generation,
                ),
            )
            conn.execute(
                """
                UPDATE job_attempt
                SET finished_at = ?, outcome = ?, error_class = ?, error_detail = ?
                WHERE job_id = ? AND worker_id = ? AND lease_generation = ? AND finished_at IS NULL
                """,
                (now_iso, eff_status, error_class, error_detail[:1000], job_id, worker_id, lease_generation),
            )
        return True

    def reclaim_expired_leases(self, backoff_seconds: int = 15) -> int:
        """Recover crashed worker leases past lease_expires_at into retry_wait or failed_terminal."""
        now = utc_now()
        now_iso = utc_iso(now)
        avail_iso = utc_iso(now + timedelta(seconds=backoff_seconds))

        with self.connect(immediate=True) as conn:
            expired = conn.execute(
                """
                SELECT job_id, worker_id, lease_generation, attempt_count, max_attempts
                FROM crawl_job
                WHERE status = 'leased' AND lease_expires_at <= ?
                """,
                (now_iso,),
            ).fetchall()

            for row in expired:
                next_status = (
                    "failed_terminal"
                    if int(row["attempt_count"]) >= int(row["max_attempts"])
                    else "retry_wait"
                )
                conn.execute(
                    """
                    UPDATE crawl_job
                    SET status = ?, available_at = ?, lease_expires_at = NULL,
                        last_error = 'lease_expired_reclaimed', updated_at = ?
                    WHERE job_id = ? AND status = 'leased' AND lease_generation = ?
                    """,
                    (next_status, avail_iso, now_iso, row["job_id"], row["lease_generation"]),
                )
                conn.execute(
                    """
                    UPDATE job_attempt
                    SET finished_at = ?, outcome = 'lease_expired', error_class = 'lease_expired'
                    WHERE job_id = ? AND worker_id = ? AND lease_generation = ? AND finished_at IS NULL
                    """,
                    (now_iso, row["job_id"], row["worker_id"], row["lease_generation"]),
                )

            # Release expired reservations or reservations whose job is no longer actively leased.
            conn.execute(
                """
                UPDATE browser_reservation
                SET released_at = ?
                WHERE released_at IS NULL
                  AND (
                      expires_at <= ?
                      OR job_id NOT IN (SELECT job_id FROM crawl_job WHERE status = 'leased')
                  )
                """,
                (now_iso, now_iso),
            )
        return len(expired)

    def reserve_tab(
        self,
        *,
        broker_id: str,
        tab_id: str,
        job_id: str,
        worker_id: str,
        lease_generation: int,
        expected_url: str,
        ttl_seconds: int = 180,
    ) -> str:
        """Ensure strictly one active navigation owner per browser tab."""
        now = utc_now()
        now_iso = utc_iso(now)
        exp_iso = utc_iso(now + timedelta(seconds=ttl_seconds))
        res_id = f"res_{uuid.uuid4().hex[:12]}"

        with self.connect(immediate=True) as conn:
            active = conn.execute(
                """
                SELECT * FROM browser_reservation
                WHERE broker_id = ? AND tab_id = ? AND released_at IS NULL AND expires_at > ?
                """,
                (broker_id, tab_id, now_iso),
            ).fetchone()
            if active and not (
                active["job_id"] == job_id
                and active["worker_id"] == worker_id
                and int(active["lease_generation"]) == lease_generation
            ):
                raise TabReservationConflictError(
                    f"Tab {tab_id} is currently reserved by job={active['job_id']} worker={active['worker_id']}"
                )

            conn.execute(
                """
                INSERT INTO browser_reservation (
                    reservation_id, broker_id, tab_id, job_id, worker_id,
                    lease_generation, expected_url, reserved_at, expires_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (res_id, broker_id, tab_id, job_id, worker_id, lease_generation, expected_url, now_iso, exp_iso),
            )
        return res_id

    def release_tab(self, reservation_id: str) -> None:
        with self.connect() as conn:
            conn.execute(
                "UPDATE browser_reservation SET released_at = ? WHERE reservation_id = ?",
                (utc_iso(), reservation_id),
            )

    def register_evidence_blob(self, blob_meta: dict[str, Any]) -> str:
        now_iso = utc_iso()
        with self.connect(immediate=True) as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO evidence_blob (
                    blob_id, sha256, rel_path, size_bytes, retention_class, verified, created_at
                ) VALUES (?, ?, ?, ?, ?, 1, ?)
                """,
                (
                    blob_meta["blob_id"],
                    blob_meta["sha256"],
                    blob_meta["rel_path"],
                    blob_meta["size_bytes"],
                    blob_meta["retention_class"],
                    now_iso,
                ),
            )
            row = conn.execute(
                "SELECT blob_id FROM evidence_blob WHERE sha256 = ?",
                (blob_meta["sha256"],),
            ).fetchone()
        return str(row["blob_id"])

    def list_referenced_blob_paths(self) -> set[str]:
        with self.connect() as conn:
            rows = conn.execute("SELECT rel_path FROM evidence_blob").fetchall()
        return {str(r["rel_path"]) for r in rows}

    def record_post_observation(
        self,
        *,
        platform: str,
        platform_post_id: str,
        source_id: str | None,
        canonical_url: str,
        author_platform_id: str,
        author_name_observed: str,
        job_id: str | None,
        observed_at: str,
        published_at: str | None,
        published_at_raw: str,
        date_precision: str,
        content_sha256: str,
        excerpt: str,
        blob_id: str | None,
        adapter_version: str,
    ) -> tuple[str, str, bool]:
        """Store source_post and post_observation separately so reposts and price edits preserve provenance."""
        sp_id = f"post_{hashlib.sha256(f'{platform}:{platform_post_id}'.encode()).hexdigest()[:14]}"
        obs_key = hashlib.sha256(f"{sp_id}:{content_sha256}:{adapter_version}".encode()).hexdigest()[:16]
        obs_id = f"obs_{obs_key}"

        with self.connect(immediate=True) as conn:
            conn.execute(
                """
                INSERT INTO source_post (
                    source_post_id, platform, platform_post_id, source_id,
                    canonical_url, author_platform_id, author_name_observed, first_seen_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(platform, platform_post_id) DO UPDATE SET
                    author_platform_id = CASE
                        WHEN excluded.author_platform_id != '' THEN excluded.author_platform_id
                        ELSE source_post.author_platform_id
                    END,
                    author_name_observed = CASE
                        WHEN excluded.author_name_observed != '' THEN excluded.author_name_observed
                        ELSE source_post.author_name_observed
                    END
                """,
                (
                    sp_id,
                    platform,
                    platform_post_id,
                    source_id,
                    canonical_url,
                    author_platform_id,
                    author_name_observed,
                    observed_at,
                ),
            )
            sp_row = conn.execute(
                "SELECT source_post_id FROM source_post WHERE platform = ? AND platform_post_id = ?",
                (platform, platform_post_id),
            ).fetchone()
            actual_sp_id = str(sp_row["source_post_id"])

            cur = conn.execute(
                """
                INSERT OR IGNORE INTO post_observation (
                    observation_id, source_post_id, job_id, observed_at, published_at,
                    published_at_raw, date_precision, content_sha256, excerpt, blob_id, adapter_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    obs_id,
                    actual_sp_id,
                    job_id,
                    observed_at,
                    published_at,
                    published_at_raw,
                    date_precision,
                    content_sha256,
                    excerpt[:4000],
                    blob_id,
                    adapter_version,
                ),
            )
            created = cur.rowcount == 1
            obs_row = conn.execute(
                """
                SELECT observation_id FROM post_observation
                WHERE source_post_id = ? AND content_sha256 = ? AND adapter_version = ?
                """,
                (actual_sp_id, content_sha256, adapter_version),
            ).fetchone()
        return actual_sp_id, str(obs_row["observation_id"]), created

    def list_pending_outbox(self, limit: int = 100) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM outbox_event WHERE status = 'pending' ORDER BY created_at ASC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    def mark_outbox_dispatched(self, event_id: str) -> None:
        with self.connect() as conn:
            conn.execute(
                "UPDATE outbox_event SET status = 'dispatched', dispatched_at = ? WHERE event_id = ?",
                (utc_iso(), event_id),
            )

    def add_suppression(self, *, contact_canonical: str | None = None, entity_id: str | None = None, reason: str) -> str:
        sup_id = f"sup_{uuid.uuid4().hex[:10]}"
        with self.connect(immediate=True) as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO suppression (suppression_id, contact_canonical, entity_id, reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (sup_id, contact_canonical, entity_id, reason, utc_iso()),
            )
        return sup_id

    def get_metrics_snapshot(self) -> dict[str, Any]:
        with self.connect() as conn:
            job_counts = {
                r["status"]: r["cnt"]
                for r in conn.execute("SELECT status, COUNT(*) AS cnt FROM crawl_job GROUP BY status").fetchall()
            }
            entity_roles = {
                r["role_class"]: r["cnt"]
                for r in conn.execute(
                    "SELECT role_class, COUNT(*) AS cnt FROM entity WHERE merged_into_entity_id IS NULL GROUP BY role_class"
                ).fetchall()
            }
            match_counts = {
                r["match_status"]: r["cnt"]
                for r in conn.execute(
                    """
                    SELECT m.match_status, COUNT(*) AS cnt
                    FROM account_match m
                    JOIN (
                        SELECT entity_id, MAX(rowid) AS max_rid
                        FROM account_match
                        GROUP BY entity_id
                    ) latest ON latest.entity_id = m.entity_id AND latest.max_rid = m.rowid
                    GROUP BY m.match_status
                    """
                ).fetchall()
            }
            totals = {
                "sources": conn.execute("SELECT COUNT(*) FROM source").fetchone()[0],
                "source_posts": conn.execute("SELECT COUNT(*) FROM source_post").fetchone()[0],
                "post_observations": conn.execute("SELECT COUNT(*) FROM post_observation").fetchone()[0],
                "entities": conn.execute("SELECT COUNT(*) FROM entity WHERE merged_into_entity_id IS NULL").fetchone()[0],
                "contact_points": conn.execute("SELECT COUNT(*) FROM contact_point").fetchone()[0],
                "shared_contacts": conn.execute("SELECT COUNT(*) FROM contact_point WHERE is_shared_contact = 1").fetchone()[0],
                "listing_offers": conn.execute("SELECT COUNT(*) FROM listing_offer").fetchone()[0],
                "property_clusters": conn.execute("SELECT COUNT(*) FROM property_cluster").fetchone()[0],
                "pending_reviews": conn.execute("SELECT COUNT(*) FROM review_task WHERE status = 'pending'").fetchone()[0],
                "pending_outbox": conn.execute("SELECT COUNT(*) FROM outbox_event WHERE status = 'pending'").fetchone()[0],
                "suppressions": conn.execute("SELECT COUNT(*) FROM suppression").fetchone()[0],
                "handoff_batches": conn.execute("SELECT COUNT(*) FROM handoff_batch").fetchone()[0],
            }
            active_idx = conn.execute(
                "SELECT version_id, source_name, checked_at, distinct_hashes, scope_label FROM account_index_version WHERE is_active = 1 LIMIT 1"
            ).fetchone()
        paused, pause_reason = self.is_globally_paused()
        return {
            "global_pause": {"paused": paused, "reason": pause_reason},
            "totals": totals,
            "jobs_by_status": job_counts,
            "entities_by_role": entity_roles,
            "latest_account_matches": match_counts,
            "active_account_index": dict(active_idx) if active_idx else None,
        }
