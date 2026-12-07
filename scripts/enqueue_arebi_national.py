"""Enqueue Official AREBI National Marketplace agent profiles (arebihome.com/id/agents/a-{ID}).

IDs 30..3450 (~62% active -> ~2,200 registered official Indonesian AREBI brokers).
Newest IDs (highest numbers) receive highest priority (P=86 -> P=80).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from r123_collector.config import load_config
from r123_collector.db import CollectorDB
from r123_collector.normalizer import extract_canonical_source_id


def main() -> None:
    cfg = load_config(Path("config.yaml"))
    db = CollectorDB(Path(cfg.paths.db_path))
    window_key = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    enqueued = 0
    skipped = 0
    # Highest IDs first (newest active AREBI registrations)
    for agent_id in range(3450, 29, -1):
        url = f"https://arebihome.com/id/agents/a-{agent_id}"
        canon_id, canon_url = extract_canonical_source_id("agency_web", url)
        prio = 86 if agent_id >= 2500 else (84 if agent_id >= 1500 else 82)
        src = db.upsert_source(
            platform="agency_web",
            canonical_source_id=canon_id,
            canonical_url=canon_url,
            source_type="agency_directory",
            title=f"AREBI National Broker #{agent_id}",
            region="Nasional",
            discovery_depth=1,
            discovery_reason="wave3_arebi_national_sweep",
        )
        _, created = db.enqueue_job(
            source_id=src["source_id"],
            platform="agency_web",
            canonical_source_id=canon_id,
            job_type="agency_directory_page",
            window_key=window_key,
            adapter_version="agency_web_v2",
            priority=prio,
            max_attempts=cfg.pipeline.max_job_attempts,
        )
        if created:
            enqueued += 1
        else:
            skipped += 1

    print(json.dumps({"arebi_enqueued": enqueued, "arebi_skipped": skipped}, indent=2))


if __name__ == "__main__":
    main()
