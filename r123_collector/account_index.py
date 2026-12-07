from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from r123_collector.config import AccountIndexConfig
from r123_collector.db import CollectorDB, utc_iso, utc_now
from r123_collector.normalizer import NORM_VERSION, fingerprint_sha256, normalize_contact_phone


class AccountIndexError(RuntimeError):
    """Raised when an account exclusion index is malformed, truncated, or missing."""


class AccountIndexService:
    """Versioned read-only R123/LBHub SHA-256 index with fail-closed freshness gates."""

    def __init__(self, db: CollectorDB, cfg: AccountIndexConfig) -> None:
        self.db = db
        self.cfg = cfg
        self._hashes: set[str] = set()
        self.active_version: dict[str, Any] | None = None

    def load_from_files(
        self,
        sha256_path: str | Path | None = None,
        meta_path: str | Path | None = None,
        *,
        scope_label: str = "lbhub_agent_contact_sha256",
    ) -> dict[str, Any]:
        """Validate full index + manifest before atomically flipping the active DB pointer."""
        idx_file = Path(sha256_path or self.cfg.sha256_path)
        mf_file = Path(meta_path or self.cfg.meta_path) if (meta_path or self.cfg.meta_path) else None

        if not idx_file.exists():
            raise AccountIndexError(f"Index file not found: {idx_file}")

        raw_bytes = idx_file.read_bytes()
        if not raw_bytes.strip():
            raise AccountIndexError("Refusing empty account index file.")

        file_checksum = hashlib.sha256(raw_bytes).hexdigest()
        lines = [ln.strip().lower() for ln in raw_bytes.decode("utf-8-sig").splitlines() if ln.strip()]

        parsed_hashes: set[str] = set()
        for line in lines:
            if len(line) == 64 and all(c in "0123456789abcdef" for c in line):
                parsed_hashes.add(line)
            else:
                norm = normalize_contact_phone(line)
                if norm:
                    parsed_hashes.add(fingerprint_sha256(norm[1]))

        if len(parsed_hashes) < self.cfg.min_expected_rows:
            raise AccountIndexError(
                f"Index row count {len(parsed_hashes)} below minimum {self.cfg.min_expected_rows}."
            )

        checked_at = utc_iso()
        source_name = idx_file.name
        if mf_file and mf_file.exists():
            meta = json.loads(mf_file.read_text(encoding="utf-8-sig"))
            checked_at = str(meta.get("checked_at") or checked_at)
            source_name = str(meta.get("source") or source_name)
            expected_count = meta.get("distinct_hashes")
            if isinstance(expected_count, int) and expected_count > 0:
                if abs(len(parsed_hashes) - expected_count) > max(5, int(expected_count * 0.02)):
                    raise AccountIndexError(
                        f"Manifest count mismatch: file has {len(parsed_hashes)} hashes vs manifest {expected_count}."
                    )

        version_id = f"idx_{file_checksum[:14]}"
        loaded_at = utc_iso()

        with self.db.connect(immediate=True) as conn:
            conn.execute("UPDATE account_index_version SET is_active = 0")
            conn.execute(
                """
                INSERT INTO account_index_version (
                    version_id, source_name, checked_at, loaded_at, distinct_hashes,
                    sha256_checksum, norm_version, scope_label, is_active
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
                ON CONFLICT(version_id) DO UPDATE SET
                    checked_at = excluded.checked_at,
                    loaded_at = excluded.loaded_at,
                    distinct_hashes = excluded.distinct_hashes,
                    is_active = 1
                """,
                (
                    version_id,
                    source_name,
                    checked_at,
                    loaded_at,
                    len(parsed_hashes),
                    file_checksum,
                    NORM_VERSION,
                    scope_label,
                ),
            )
            row = conn.execute(
                "SELECT * FROM account_index_version WHERE version_id = ?",
                (version_id,),
            ).fetchone()

        self._hashes = parsed_hashes
        self.active_version = dict(row)
        return self.active_version

    def age_hours(self) -> float | None:
        if not self.active_version:
            return None
        try:
            ts = datetime.fromisoformat(str(self.active_version["checked_at"]).replace("Z", "+00:00"))
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            return max(0.0, (utc_now() - ts).total_seconds() / 3600.0)
        except ValueError:
            return None

    def is_fresh(self, *, for_handoff: bool = False) -> tuple[bool, str]:
        if not self.active_version or not self._hashes:
            return False, "lookup_unavailable: no validated account index loaded."
        age = self.age_hours()
        if age is None:
            return False, "lookup_stale: unable to parse index checked_at timestamp."
        limit = self.cfg.max_handoff_age_hours if for_handoff else self.cfg.max_collection_age_hours
        if age > limit:
            return False, f"lookup_stale: index is {age:.1f}h old (limit {limit:.1f}h)."
        return True, f"healthy ({age:.1f}h old, {len(self._hashes)} hashes)"

    def match_contact(
        self,
        *,
        contact_canonical: str,
        contact_sha256: str,
        is_shared_contact: bool,
        identity_quality: str,
        for_handoff: bool = False,
    ) -> dict[str, Any]:
        """Return an auditable PLAN Section 8.2 account match verdict."""
        if not self.active_version or not self._hashes:
            return {
                "match_status": "lookup_unavailable",
                "match_method": "none",
                "index_version_id": None,
                "scope_caveat": "Account index unavailable; negative claim withheld.",
            }

        fresh, detail = self.is_fresh(for_handoff=for_handoff)
        version_id = self.active_version["version_id"]
        scope = self.active_version["scope_label"]
        if not fresh:
            return {
                "match_status": "lookup_stale",
                "match_method": "freshness_gate",
                "index_version_id": version_id,
                "scope_caveat": detail,
            }

        in_index = contact_sha256 in self._hashes
        if in_index:
            if is_shared_contact:
                return {
                    "match_status": "shared_business_contact",
                    "match_method": "phone_sha256_exact",
                    "index_version_id": version_id,
                    "scope_caveat": f"Shared business contact matched {scope}; individual relationship requires review.",
                }
            return {
                "match_status": "known_individual_account",
                "match_method": "phone_sha256_exact",
                "index_version_id": version_id,
                "scope_caveat": f"Matched {scope} (includes active, inactive, and homeowner accounts).",
            }

        if is_shared_contact:
            return {
                "match_status": "shared_business_contact",
                "match_method": "shared_contact_guard",
                "index_version_id": version_id,
                "scope_caveat": f"Shared contact not found in {scope}; requires individual verification.",
            }

        if identity_quality == "ambiguous":
            return {
                "match_status": "ambiguous_identity",
                "match_method": "identity_gate",
                "index_version_id": version_id,
                "scope_caveat": f"Not found in {scope}, but agent identity evidence is ambiguous.",
            }

        return {
            "match_status": "no_match_in_lbhub",
            "match_method": "phone_sha256_exact",
            "index_version_id": version_id,
            "scope_caveat": (
                f"No exact match in {scope} ({self.active_version['distinct_hashes']} hashes); "
                "does not guarantee absence of an account under alternate phone/email."
            ),
        }
