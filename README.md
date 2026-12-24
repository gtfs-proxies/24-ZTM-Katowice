# ZTM Katowice GTFS proxy

Downloads complementary GZM/ZTM schedules, builds one feed from them, and publishes
versioned GitHub releases.

[Download the latest GTFS ZIP](https://github.com/gtfs-proxies/24-ZTM-Katowice/releases/latest/download/24-ZTM-Katowice.zip)
or browse [versioned releases](https://github.com/gtfs-proxies/24-ZTM-Katowice/releases).
Raw `feed/` files are no longer tracked on `main`; use the release asset, not
the repository source archive. Older commits, tags, and release assets are unchanged.

## Pipeline

`.github/workflows/download-feeds.yml` runs on pushes to `main` and daily at
23:36 UTC. ZTM publishes a daily batch of archives that each cover a few days and
reuse service IDs, so they must not be merged by `service_id`.

The `download` job publishes the feed:

1. Calculate the next `YEAR.NUMBER` version from remote tag names and restore the
   source archives of the last seven days from the Actions cache.
2. `get-release-url.sh` selects up to 30 schedule URLs from the extended GZM
   dataset, which is more than a daily batch. `download.sh` downloads them into
   `/tmp/$FEED_NAME/original/`. Archives dated more than seven days ago are removed.
3. Build `24-ZTM-Katowice.zip` with
   [gtfs-feed-builder](https://github.com/gtfs-proxies/gtfs-feed-builder) and the
   rules in `feed.toml`. The build fails, and nothing is published, if one of the next
   seven days has no trips or a source archive is broken or incomplete. Its warnings
   are shown on the run, and the full report is the `build-report` artifact.
4. Publish the ZIP with a version tag pointing to the source commit used for the
   build. The workflow does not commit generated data or use Git LFS.

The builder is pinned by version and checksum in the workflow. To update it, change both.

### Comparison with the old pipeline

After publishing, the `old-pipeline` job runs the previous pipeline on the same
archives. Its feed is never published; it is kept for 14 days as the
`old-pipeline-feed` artifact. `compare-feeds.py` then writes a table to the run summary
that counts missing and wrong trips per day in both feeds, with the ZTM archives as the
reference. The job fails if the **published** feed differs from the archives. Errors in
the old feed are expected. To compare two feeds locally:

```sh
python3 compare-feeds.py original/ published=24-ZTM-Katowice.zip old=old.zip
```

The old pipeline works as follows:

1. `merge-incremental.sh` passes newest archives first and the previous master last
   to `gtfsmerge.py`. The merger prunes expired-only services and unused shapes while
   writing a temporary archive, then replaces `/tmp/$FEED_NAME/output.zip` on success.
2. Cache the merged master; run `gtfstidy` into `tidied.zip`; extract into `feed/`.
   The merged calendar has several rows for a reused service ID, and `gtfstidy` keeps
   only one of them. This is why whole days are missing.
3. Clean whitespace, normalize routes, clear detected overlapping blocks, round
   geometry/distances, and derive service dates. Generate feed metadata and package
   `feed/`.

Trip timelines and shapes are replaced as whole groups by priority. Retention
therefore does **not** guarantee every retained trip is recent.
`prune-old-services.py` is a standalone legacy directory pruner, not a pipeline
step; running it after merging would duplicate retention work.

To retire the old pipeline, remove the `old-pipeline` job and the scripts that only it
uses.

## Development

Use Linux, Python 3.14, Bash, and Git for the offline tests. The workflow
additionally needs curl, jq, wget, zip/unzip, Go, `gtfstidy`, and the
GitHub CLI (`gh`, preinstalled on the GitHub-hosted runner). The workflow records
its current install commands. `home-pl.pem` is the CA bundle used for upstream
HTTPS requests.

```sh
PYTHONDONTWRITEBYTECODE=1 TMPDIR=/tmp python3 -B -m unittest discover -s tests -v
for script in *.sh; do bash -n "$script" || exit; done
git diff --check
```

Tests are offline and use temporary synthetic feeds. Run processing scripts only
in a disposable checkout/feed directory: they rewrite files relative to the
current directory. Set `FEED_NAME=24-ZTM-Katowice` for pipeline shell scripts.
CSV rewrites stage files under `/tmp/$FEED_NAME/` (default `24-ZTM-Katowice`);
the staging directory must share a filesystem with the source for replacement.

`.github/workflows/tests.yml` runs these checks on pull requests and code changes
on `main`, using Python 3.14 only. It has read-only permissions, skips LFS
downloads, and cannot publish feeds. Its checkout and Python setup actions are
pinned to reviewed v6 revisions (Node 24); update their SHAs deliberately.

See [agent guidance](AGENTS.md) and the [repository review](docs/review.md).
