-- PostgreSQL 16 schema matching PLAN.md Sections 11 & 14 for multi-worker scale.
-- Use FOR UPDATE SKIP LOCKED on crawl_job claims and INSERT ... ON CONFLICT for idempotency.

CREATE TABLE IF NOT EXISTS source_policy (
    policy_id TEXT PRIMARY KEY,
    platform TEXT NOT NULL,
    access_class TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('approved', 'pending_review', 'blocked')),
    reviewer TEXT,
    retention_days INTEGER NOT NULL DEFAULT 180,
    notes TEXT DEFAULT '',
    effective_at TIMESTAMPTZ NOT NULL DEFAULT now()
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
    cooldown_until TIMESTAMPTZ,
    last_observed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (platform, canonical_source_id)
);

CREATE TABLE IF NOT EXISTS crawl_job (
    job_id TEXT PRIMARY KEY,
    job_key TEXT NOT NULL UNIQUE,
    job_key_payload JSONB NOT NULL,
    source_id TEXT REFERENCES source(source_id),
    platform TEXT NOT NULL,
    job_type TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'queued', 'leased', 'succeeded', 'retry_wait',
        'paused_access', 'paused_auth', 'paused_quality',
        'failed_terminal', 'cancelled'
    )),
    priority INTEGER NOT NULL DEFAULT 20,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    worker_id TEXT,
    lease_generation INTEGER NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    checkpoint_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_crawl_job_claim
    ON crawl_job (status, priority DESC, available_at, job_id);

CREATE TABLE IF NOT EXISTS job_attempt (
    attempt_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES crawl_job(job_id),
    worker_id TEXT NOT NULL,
    lease_generation INTEGER NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    outcome TEXT,
    error_class TEXT,
    error_detail TEXT
);

CREATE TABLE IF NOT EXISTS browser_reservation (
    reservation_id TEXT PRIMARY KEY,
    broker_id TEXT NOT NULL,
    tab_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES crawl_job(job_id),
    worker_id TEXT NOT NULL,
    lease_generation INTEGER NOT NULL,
    expected_url TEXT NOT NULL,
    reserved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    released_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS evidence_blob (
    blob_id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL UNIQUE,
    rel_path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    retention_class TEXT NOT NULL DEFAULT 'business_excerpt_180d',
    verified BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS source_post (
    source_post_id TEXT PRIMARY KEY,
    platform TEXT NOT NULL,
    platform_post_id TEXT NOT NULL,
    source_id TEXT REFERENCES source(source_id),
    canonical_url TEXT NOT NULL,
    author_platform_id TEXT DEFAULT '',
    author_name_observed TEXT DEFAULT '',
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (platform, platform_post_id)
);

CREATE TABLE IF NOT EXISTS post_observation (
    observation_id TEXT PRIMARY KEY,
    source_post_id TEXT NOT NULL REFERENCES source_post(source_post_id),
    job_id TEXT REFERENCES crawl_job(job_id),
    observed_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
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
    role_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    identity_quality TEXT NOT NULL DEFAULT 'provisional',
    service_areas JSONB NOT NULL DEFAULT '[]'::jsonb,
    discovery_cities JSONB NOT NULL DEFAULT '[]'::jsonb,
    merged_into_entity_id TEXT REFERENCES entity(entity_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS contact_point (
    contact_id TEXT PRIMARY KEY,
    contact_type TEXT NOT NULL,
    canonical_value TEXT NOT NULL,
    raw_value TEXT NOT NULL,
    norm_version TEXT NOT NULL,
    sha256_fingerprint TEXT NOT NULL,
    is_shared_contact BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (contact_type, canonical_value, norm_version)
);

CREATE TABLE IF NOT EXISTS entity_contact_claim (
    claim_id TEXT PRIMARY KEY,
    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
    contact_id TEXT NOT NULL REFERENCES contact_point(contact_id),
    ownership_type TEXT NOT NULL DEFAULT 'unknown',
    confidence DOUBLE PRECISION NOT NULL DEFAULT 0.5,
    evidence_observation_id TEXT REFERENCES post_observation(observation_id),
    status TEXT NOT NULL DEFAULT 'active',
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (entity_id, contact_id, evidence_observation_id)
);

CREATE TABLE IF NOT EXISTS account_index_version (
    version_id TEXT PRIMARY KEY,
    source_name TEXT NOT NULL,
    checked_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    distinct_hashes INTEGER NOT NULL,
    sha256_checksum TEXT NOT NULL,
    norm_version TEXT NOT NULL,
    scope_label TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS account_match (
    match_id TEXT PRIMARY KEY,
    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
    contact_id TEXT REFERENCES contact_point(contact_id),
    index_version_id TEXT REFERENCES account_index_version(version_id),
    match_status TEXT NOT NULL,
    match_method TEXT NOT NULL,
    scope_caveat TEXT NOT NULL,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox_event (
    event_id TEXT PRIMARY KEY,
    event_key TEXT NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    dispatched_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS suppression (
    suppression_id TEXT PRIMARY KEY,
    contact_canonical TEXT UNIQUE,
    entity_id TEXT REFERENCES entity(entity_id),
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS handoff_batch (
    batch_id TEXT PRIMARY KEY,
    campaign TEXT NOT NULL,
    index_version_id TEXT REFERENCES account_index_version(version_id),
    pipeline_version TEXT NOT NULL,
    ready_count INTEGER NOT NULL DEFAULT 0,
    review_count INTEGER NOT NULL DEFAULT 0,
    manifest_sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS handoff_item (
    handoff_item_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES handoff_batch(batch_id),
    entity_id TEXT NOT NULL REFERENCES entity(entity_id),
    campaign TEXT NOT NULL,
    policy_period TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'exported',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (entity_id, campaign, policy_period)
);
