#!/usr/bin/env python3
"""Compare built feeds with the ZTM archives they came from, day by day.

    compare-feeds.py /tmp/24-ZTM-Katowice/original published=new.zip [other=other.zip ...]

For every date, the newest archive with service on it says which trips are right. Trips are
compared by route number and type, stops and times, not by ID, so that renaming a trip or a
route is not a difference.
Prints a Markdown table. Fails if the first feed, the published one, differs from the archives.
"""

import argparse
from collections import Counter, defaultdict
import csv
import datetime as dt
from io import TextIOWrapper
import multiprocessing
from pathlib import Path
import sys
import tomllib
import zipfile

WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
CONFIG = Path(__file__).with_name("feed.toml")
# No-break space, zero-width characters and byte order marks, which gtfs-feed-builder removes.
INVISIBLE = dict.fromkeys(map(ord, "\u00a0\u200b\u200c\u200d\ufeff"))


def rows(archive, name):
    if name in archive.namelist():
        with archive.open(name) as raw:
            yield from csv.DictReader(TextIOWrapper(raw, encoding="utf-8-sig", newline=""))


def parse_date(text):
    return dt.datetime.strptime(text.strip(), "%Y%m%d").date()


def seconds(text):
    hours, minutes, secs = text.split(":")
    return int(hours) * 3600 + int(minutes) * 60 + int(secs)


def service_dates(archive):
    services = defaultdict(set)
    for row in rows(archive, "calendar.txt"):
        day, end = parse_date(row["start_date"]), parse_date(row["end_date"])
        while day <= end:
            if row[WEEKDAYS[day.weekday()]] == "1":
                services[row["service_id"]].add(day)
            day += dt.timedelta(days=1)
    for row in rows(archive, "calendar_dates.txt"):
        days = services[row["service_id"]]
        change = days.add if row["exception_type"] == "1" else days.discard
        change(parse_date(row["date"]))
    return services


def covered_dates(path):
    """The dates on which an archive has trips."""
    with zipfile.ZipFile(path) as archive:
        services = service_dates(archive)
        used = {row["service_id"] for row in rows(archive, "trips.txt")}
    return set().union(*(services[service] for service in used if service in services))


def is_dropped(row, rules):
    code, name = (row.get("stop_code") or "").strip(), row["stop_name"].strip().lower()
    return any(
        code.startswith(rule.get("code_prefix", ""))
        and name.startswith(rule.get("name_prefix", "").lower())
        and rule.get("name_contains", "").lower() in name
        for rule in rules
    )


def dropped_stops(paths, rules):
    """Stops that are not for passengers, as the newest archive that lists them says."""
    stops = {}
    for path in paths:
        with zipfile.ZipFile(path) as archive:
            for row in rows(archive, "stops.txt"):
                stops.setdefault(row["stop_id"], is_dropped(row, rules))
    return {stop for stop, dropped in stops.items() if dropped}


def route_names(archive):
    """The number and type of each route, or its long name and type if it has no number."""
    names = {}
    for row in rows(archive, "routes.txt"):
        number, name = ((row.get(column) or "").translate(INVISIBLE).strip()
                        for column in ("route_short_name", "route_long_name"))
        # gtfs-feed-builder changes the case of long names.
        names[row["route_id"]] = number or name.lower(), row["route_type"]
    return names


def journeys(job):
    """For every wanted date, how often each journey runs."""
    path, wanted, dropped = job
    with zipfile.ZipFile(path) as archive:
        services = {service: days & wanted for service, days in service_dates(archive).items()}
        routes = route_names(archive)
        trips = {
            row["trip_id"]: (routes.get(row["route_id"]), services[row["service_id"]])
            for row in rows(archive, "trips.txt") if services.get(row["service_id"])
        }
        calls = defaultdict(list)
        with archive.open("stop_times.txt") as raw:
            reader = csv.reader(TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            header = next(reader)
            trip, stop, sequence, arrival, departure = map(header.index, (
                "trip_id", "stop_id", "stop_sequence", "arrival_time", "departure_time"))
            for row in reader:
                if row[trip] in trips and row[stop] not in dropped:
                    calls[row[trip]].append((
                        int(row[sequence]), row[stop], seconds(row[arrival]), seconds(row[departure])))
    result = defaultdict(Counter)
    for name, stops in calls.items():
        if len(stops) >= 2:
            route, days = trips[name]
            journey = hash((route, tuple(call[1:] for call in sorted(stops))))
            for day in days:
                result[day][journey] += 1
    return dict(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--from", dest="start", type=dt.date.fromisoformat,
                        default=dt.datetime.now(dt.timezone.utc).date(),
                        help="first date to compare (default: the current UTC date)")
    parser.add_argument("archives", type=Path, help="directory with the ZTM archives")
    parser.add_argument("feeds", nargs="+", metavar="NAME=ZIP")
    args = parser.parse_args()
    feeds = [feed.partition("=")[::2] for feed in args.feeds]
    # The file names start with a date and a serial number.
    archives = sorted(args.archives.glob("*.zip"), key=lambda path: path.name, reverse=True)
    if not archives:
        parser.error(f"no archives in {args.archives}")

    # Forked workers share the hash seed, so their hashes can be compared.
    with multiprocessing.get_context("fork").Pool() as pool:
        covered = pool.map(covered_dates, archives, chunksize=1)
        chosen = defaultdict(set)
        taken = set()
        for path, days in zip(archives, covered):
            days = {day for day in days if day >= args.start} - taken
            if days:
                chosen[path] = days
                taken |= days
        built = pool.map(covered_dates, [path for _, path in feeds], chunksize=1)
        days = sorted(taken | {day for dates in built for day in dates if day >= args.start})
        rules = tomllib.loads(CONFIG.read_text(encoding="utf-8")).get("drop_stops", [])
        dropped = dropped_stops(chosen, rules)
        jobs = [(path, wanted, dropped) for path, wanted in chosen.items()]
        jobs += [(path, set(days), dropped) for _, path in feeds]
        results = pool.map(journeys, jobs, chunksize=1)

    expected = {day: found for part in results[:len(chosen)] for day, found in part.items()}
    results = results[len(chosen):]
    names = [name for name, _ in feeds]
    print("| Date | Trips in the ZTM archives | " + " | ".join(
        f"{name}: missing | {name}: wrong" for name in names) + " |")
    print("| --- | ---: |" + " ---: | ---: |" * len(names))
    totals, good_days = [0] * (1 + 2 * len(names)), [0] * len(names)
    for day in days:
        right = expected.get(day, Counter())
        numbers = [sum(right.values())]
        for index, result in enumerate(results):
            found = result.get(day, Counter())
            # Wrong trips belong to another date, or run more often than in the archive.
            missing, wrong = sum((right - found).values()), sum((found - right).values())
            numbers += [missing, wrong]
            good_days[index] += not missing and not wrong
        totals = [total + number for total, number in zip(totals, numbers)]
        print(f"| {day:%Y-%m-%d %a} | " + " | ".join(map(str, numbers)) + " |")
    print("| **Total** | " + " | ".join(f"**{total}**" for total in totals) + " |")
    print()
    for name, good in zip(names, good_days):
        print(f"- **{name}**: {good} of {len(days)} days match the archives")
    return 0 if good_days[0] == len(days) else 1


if __name__ == "__main__":
    sys.exit(main())
