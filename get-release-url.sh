#!/bin/bash
set -euo pipefail

#
# get URLs of the newest GTFS archives, newest first; fails if there are none
#

# Extended dataset, GTFS feeds are exclusive e.g. for one day, can be user after merging.
DATASET_URL="https://otwartedane.metropoliagzm.pl/dataset/317435cc-0075-4d10-b8ef-6e9b0010e90a.jsonld"

# Simple dataset, can be used as is
# DATASET_URL="https://otwartedane.metropoliagzm.pl/dataset/5d8d7145-1be1-4ed2-9c18-5535e056a56d.jsonld"

# A daily batch has had up to 13 archives, each for other dates. Taking only the newest 10
# would lose the first days, so the limit is well above that.
curl --fail --silent --show-error --connect-timeout 30 --max-time 120 \
    --retry 2 --retry-connrefused "$DATASET_URL" |
    jq -er '
        [."@graph"[]."dcat:accessURL"."@id" | strings
         | select(test("/schedule_ztm_[0-9]{4}\\.[0-9]{2}\\.[0-9]{2}_[^/[:space:]]*\\.zip$"))]
        | unique | sort_by(split("/")[-1]) | reverse | .[:30]
        | if length == 0 then error("No schedule archives in the ZTM dataset") else .[] end
    '
