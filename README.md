# ZTM Katowice GTFS proxy

Downloads complementary GZM/ZTM schedules, builds one feed from them, and publishes
versioned GitHub releases.

[Download the latest GTFS ZIP](https://github.com/gtfs-proxies/24-ZTM-Katowice/releases/latest/download/24-ZTM-Katowice.zip)
or browse [versioned releases](https://github.com/gtfs-proxies/24-ZTM-Katowice/releases).
Raw `feed/` files are no longer tracked on `main`; use the release asset, not
the repository source archive. Older commits, tags, and release assets are unchanged.

### Experimental feed with shapes from OpenStreetMap

[24-ZTM-Katowice-osm-experimental.zip](https://github.com/gtfs-proxies/24-ZTM-Katowice/releases/latest/download/24-ZTM-Katowice-osm-experimental.zip)
has the same trips, times and stops as the normal feed, but its shapes follow the roads and
tram tracks of [OpenStreetMap](https://www.openstreetmap.org/copyright). ZTM's own shapes are
often several metres beside the road.

- It is an experiment: some shapes may take the wrong road, and it may change or disappear.
- It is added to a release a few minutes after the normal feed, and is missing if it could
  not be built. Then the link above does not work until the next release.
- Its shapes are data from OpenStreetMap contributors under the
  [ODbL](https://opendatacommons.org/licenses/odbl/1-0/). The normal feed has no data from
  OpenStreetMap.

## Pipeline

`.github/workflows/download-feeds.yml` runs on pushes to `main` and daily at
10:17 UTC, when ZTM has finished uploading the archives of the day. GitHub usually starts
scheduled runs some hours late. ZTM publishes a daily batch of archives that each cover a
few days and reuse service IDs, so they must not be merged by `service_id`.

The `fetch-1` job downloads the archives, and the `publish` job builds and publishes the feeds:

1. Restore the source archives of the last seven days from the Actions cache.
   `get-release-url.sh` selects up to 30 schedule URLs from the extended GZM
   dataset, which is more than a daily batch. `download.sh` downloads those that are not
   cached yet into `/tmp/$FEED_NAME/original/`. Archives dated more than seven days ago are
   skipped or removed. The result is saved in the cache for the `publish` job.

   ZTM's server does not answer some of GitHub's runners at all. If the list or an archive
   cannot be downloaded, `fetch-2` to `fetch-5` try again one after another, each on a new
   runner. If all five fail, the run fails and nothing is published.
2. Calculate the next `YEAR.NUMBER` version from remote tag names.
3. Build `24-ZTM-Katowice.zip` with
   [gtfs-feed-builder](https://github.com/gtfs-proxies/gtfs-feed-builder) and the
   rules in `feed.toml`. The build fails, and nothing is published, if one of the next
   seven days has no trips or a source archive is broken or incomplete. Its warnings
   are shown on the run, and the full report is the `build-report` artifact.
4. Publish the ZIP with a version tag pointing to the source commit used for the
   build. The workflow does not commit generated data or use Git LFS.
5. Check the published feed, as described below.
6. Download today's OpenStreetMap extract of the Silesian Voivodeship from
   [Geofabrik](https://download.geofabrik.de/europe/poland/slaskie.html), build the feed again
   with `--osm`, and add it to the release as `24-ZTM-Katowice-osm-experimental.zip`. The full
   report is the `build-report-osm-experimental` artifact.

The builder is pinned by version and checksum in the workflow. To update it, change both.

### Check of the published feed

After publishing, `compare-feeds.py` writes a table to the run summary that counts
missing and wrong trips per day, with the ZTM archives as the only reference. The run
fails if the published feed differs from them, but the release stays. The experimental feed
gets the same check before it is added, and is left out if it differs. To check a feed
locally, or several at once, e.g. from two builder versions:

```sh
python3 compare-feeds.py original/ published=24-ZTM-Katowice.zip other=other.zip
```

### The previous pipeline

Until 24 December 2026 the feed was built with `gtfsmerge.py`, `gtfstidy` and several
clean-up scripts. They merged by `service_id` and lost whole days, so they were removed.
They are still in the Git history, e.g. in commit `67a9481`. `prune-old-services.py`, which
removed expired services from an unpacked `feed/` directory, is there too; the builder's
`--keep-past-days` does this now.

## Known risks

- `download-feeds.yml` uses the checkout and cache actions by version tag, not by commit SHA.

## Development

Use Linux, Python 3.14, Bash, and Git for the offline tests. The workflow
additionally needs curl, jq, wget, unzip, and the GitHub CLI (`gh`), which are
preinstalled on the GitHub-hosted runner. The download tests need jq and unzip.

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

See [agent guidance](AGENTS.md).
