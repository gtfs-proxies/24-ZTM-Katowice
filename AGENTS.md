# Agent guide

## Scope and safety
- This repository publishes the ZTM Katowice GTFS proxy. See `README.md` for the
  pipeline and `docs/review.md` for known risks and follow-up work.
- Fetch upstream before starting a branch. Do not commit directly to `main`.
- Keep commits small and focused. Include this trailer in every commit:
  `Co-authored-by: GPT-6.1 Sol (OpenCode) <noreply@openai.com>`.
- Do not push, merge, trigger publishing, or regenerate tracked `feed/` data
  unless explicitly requested. Preserve unrelated changes and local ZIP files.
- Do not remove legacy entry points just because the workflow no longer uses
  them; check callers and document any intentional compatibility break.

## Data invariants
- The published feed is built by `gtfs-feed-builder`; fix merge problems there, and keep
  rules that only apply to ZTM in `feed.toml`.
- `compare-feeds.py` must stay independent of the builder and take the ZTM archives
  as its only reference.
- Source archives are not interchangeable full snapshots: each covers a few dates and
  reuses service IDs for other trips. Never merge them by `service_id`.
- Use `/tmp/$FEED_NAME/` for pipeline intermediates. No additional Python
  dependencies are needed for tests.
- Keep download/cache behavior deterministic. Pin and document new dependencies.

## Verification
Run from the repository root on Linux with Python 3.14 and Git:

```sh
PYTHONDONTWRITEBYTECODE=1 TMPDIR=/tmp python3 -B -m unittest discover -s tests -v
for script in *.sh; do bash -n "$script" || exit; done
git diff --check
```

Tests use synthetic feeds and temporary directories, not the live `feed/`.
Set `TMPDIR` to an existing writable directory under `/tmp` if needed. Add
regression tests for changed behavior. Unit tests are not a full GTFS
validation; publishing changes also need a reviewed Actions run and release ZIP.
