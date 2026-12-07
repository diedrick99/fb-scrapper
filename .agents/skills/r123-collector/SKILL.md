---
name: r123-collector
description: >-
  1-agent property prospect collector implementing PLAN.md v1.0 with transactional
  leasing, fencing, outbox, shared-contact entity resolution, property clustering,
  versioned R123 SHA-256 matching, human review queue, and formula-safe handoff exports.
---

# R123 Property Prospect Collector (`r123-collect`)

1. Check session & index health first:
   ```bash
   r123-collect health --json
   ```
   Exit codes: `0` OK, `2` LOGIN_REQUIRED (ask operator to run `r123-collect login`), `3` CHECKPOINT_OR_CHALLENGE (stop immediately; never bypass CAPTCHA/checkpoint), `4` PAUSED_OR_STALE.
2. Enqueue targets (specific Facebook Group URL, city search seed, or public agency directory URL):
   ```bash
   r123-collect enqueue --url "https://www.facebook.com/groups/<GROUP_ID>" --region "BSD" --json
   r123-collect seed --city "Jakarta" --city "Bandung" --json
   ```
3. Run 1 scraping agent:
   ```bash
   r123-collect run --max-jobs 10 --max-scrolls 8 --json
   ```
4. Inspect status, resolve review tasks, and export controlled handoff batches:
   ```bash
   r123-collect status --json
   r123-collect review list --json
   r123-collect export --campaign r123_acq_2026 --json
   ```
