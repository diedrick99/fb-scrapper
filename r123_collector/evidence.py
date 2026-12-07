from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
import uuid
from pathlib import Path
from typing import Any


class DiskSpaceError(RuntimeError):
    """Raised when local storage falls below the minimum free space guardrail."""


class EvidenceStore:
    """Content-addressed local evidence blob store with write-then-verify semantics."""

    def __init__(self, base_dir: str | Path, min_free_mb: int = 100) -> None:
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.min_free_bytes = max(0, min_free_mb) * 1024 * 1024

    def check_disk_space(self) -> None:
        if self.min_free_bytes <= 0:
            return
        usage = shutil.disk_usage(self.base_dir)
        if usage.free < self.min_free_bytes:
            raise DiskSpaceError(
                f"Low disk space in {self.base_dir}: {usage.free // (1024 * 1024)} MB free."
            )

    def write_json_blob(
        self,
        payload: dict[str, Any],
        retention_class: str = "business_excerpt_180d",
    ) -> dict[str, Any]:
        """Write blob atomically and verify SHA-256 before any DB commit references it."""
        self.check_disk_space()
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()
        subdir = self.base_dir / digest[:2]
        subdir.mkdir(parents=True, exist_ok=True)
        rel_path = f"{digest[:2]}/{digest}.json"
        final_path = self.base_dir / rel_path

        if not final_path.exists():
            tmp_path = subdir / f".{digest}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp"
            try:
                tmp_path.write_bytes(raw)
                verified_hash = hashlib.sha256(tmp_path.read_bytes()).hexdigest()
                if verified_hash != digest:
                    raise OSError("Blob checksum verification failed after write.")
                os.replace(tmp_path, final_path)
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise

        return {
            "blob_id": f"blob_{digest[:16]}",
            "sha256": digest,
            "rel_path": rel_path,
            "size_bytes": len(raw),
            "retention_class": retention_class,
        }

    def verify_blob(self, rel_path: str, expected_sha256: str) -> bool:
        full_path = self.base_dir / rel_path
        if not full_path.exists():
            return False
        actual = hashlib.sha256(full_path.read_bytes()).hexdigest()
        return actual == expected_sha256

    def read_blob(self, rel_path: str) -> dict[str, Any]:
        full_path = self.base_dir / rel_path
        return json.loads(full_path.read_text(encoding="utf-8"))

    def reconcile_orphans(
        self,
        referenced_rel_paths: set[str],
        grace_seconds: float = 3600.0,
        delete: bool = False,
    ) -> list[str]:
        """Identify (and optionally prune) blobs not referenced in DB beyond the grace window."""
        now = time.time()
        orphans: list[str] = []
        for path in self.base_dir.rglob("*.json"):
            rel = path.relative_to(self.base_dir).as_posix()
            if rel in referenced_rel_paths:
                continue
            age = now - path.stat().st_mtime
            if age >= grace_seconds:
                orphans.append(rel)
                if delete:
                    path.unlink(missing_ok=True)
        return orphans
