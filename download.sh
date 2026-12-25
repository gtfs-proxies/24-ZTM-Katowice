#!/bin/bash
set -euo pipefail

# Any failure stops the script, so that no feed is published without the newest archives.
urls=$(./get-release-url.sh)
cutoff=$(date -d '7 days ago' +'%Y.%m.%d')
root="/tmp/${FEED_NAME:?Set FEED_NAME}"
mkdir -p "$root/original"
stage=$(mktemp -d "$root/download.XXXXXX")
trap 'rm -rf -- "$stage"' EXIT
recent=0

for url in $urls; do
    name=${url##*/}
    date=${name#schedule_ztm_}
    if [[ "${date%%_*}" < "$cutoff" ]]; then
        echo "Skipping $name, older than 7 days"
        continue
    fi
    recent=$((recent + 1))
    # ZTM gives every archive a new name, so an intact cached one is still current.
    if [[ -f "$root/original/$name" ]] && unzip -tq "$root/original/$name" > /dev/null; then
        echo "Using cached $name"
        continue
    fi
    wget --no-verbose --timeout=30 --tries=3 --waitretry=30 --retry-connrefused \
        --retry-on-http-error=429,500,502,503,504 -O "$stage/$name" "$url"
    unzip -tq "$stage/$name"
    mv -f -- "$stage/$name" "$root/original/$name"
done

if [[ "$recent" == 0 ]]; then
    echo "ZTM lists no archives since $cutoff; not publishing from the cache alone" >&2
    exit 1
fi
