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

The `download` job builds and publishes the feed:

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

### Check of the published feed

After publishing, `compare-feeds.py` writes a table to the run summary that counts
missing and wrong trips per day, with the ZTM archives as the only reference. The run
fails if the published feed differs from them, but the release stays. To check a feed
locally, or several at once, e.g. from two builder versions:

```sh
python3 compare-feeds.py original/ published=24-ZTM-Katowice.zip other=other.zip
```

### The previous pipeline

Until 24 December 2026 the feed was built with `gtfsmerge.py`, `gtfstidy` and several
clean-up scripts. They merged by `service_id` and lost whole days, so they were removed.
They are still in the Git history, e.g. in commit `67a9481`. `prune-old-services.py` is
older and was not part of that pipeline. It removes expired services from an unpacked
`feed/` directory; no workflow uses it.

## Development

Use Linux, Python 3.14, Bash, and Git for the offline tests. The workflow
additionally needs curl, jq, wget, unzip, and the GitHub CLI (`gh`), which are
preinstalled on the GitHub-hosted runner. `home-pl.pem` is the CA bundle used for
upstream HTTPS requests.

```sh
PYTHONDONTWRITEBYTECODE=1 TMPDIR=/tmp python3 -B -m unittest discover -s tests -v
for script in *.sh; do bash -n "$script" || exit; done
git diff --check
```

Tests are offline and use temporary synthetic feeds. Set `FEED_NAME=24-ZTM-Katowice`
for `download.sh`.

`.github/workflows/tests.yml` runs these checks on pull requests and code changes
on `main`, using Python 3.14 only. It has read-only permissions, skips LFS
downloads, and cannot publish feeds. Its checkout and Python setup actions are
pinned to reviewed v6 revisions (Node 24); update their SHAs deliberately.

See [agent guidance](AGENTS.md) and the [repository review](docs/review.md).
