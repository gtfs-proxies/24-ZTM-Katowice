from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile


SCRIPT = Path(__file__).resolve().parents[1] / "compare-feeds.py"
STOPS = "stop_id,stop_code,stop_name\nA,1,Alfa\nB,2,Beta\nT,3,Zajezdnia [tech]\nG,GR1,Granica stref\n"
MINUTES = {"T": 0, "A": 1, "G": 2, "B": 3}
MONDAY, TUESDAY = "20261228", "20261229"


class CompareFeedsTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / "original").mkdir()

    def write(self, name, services, trips):
        """services: {id: (first date, last date)}; trips: {id: (service, hour, stops)}"""
        calendar = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
        calendar += "".join(f"{s},1,1,1,1,1,1,1,{a},{b}\n" for s, (a, b) in services.items())
        rows = "route_id,service_id,trip_id\n" + "".join(
            f"R,{service},{trip}\n" for trip, (service, _, _) in trips.items())
        times = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" + "".join(
            f"{trip},{hour}:0{MINUTES[stop]}:00,{hour}:0{MINUTES[stop]}:00,{stop},{i}\n"
            for trip, (_, hour, stops) in trips.items() for i, stop in enumerate(stops))
        path = self.root / name
        with zipfile.ZipFile(path, "w") as archive:
            for table, text in (("calendar.txt", calendar), ("trips.txt", rows),
                                ("stop_times.txt", times), ("stops.txt", STOPS)):
                archive.writestr(table, "\ufeff" + text)
        return path

    def compare(self, *feeds):
        result = subprocess.run(
            [sys.executable, SCRIPT, "--from", "2026-12-28", self.root / "original",
             *(f"{name}={path}" for name, path in feeds)],
            capture_output=True, text=True)
        self.assertEqual(result.stderr, "")
        return result.returncode, result.stdout

    def two_archives(self):
        # "4" stands for other trips in each archive, and the newer one takes over Tuesday.
        self.write("original/schedule_1.zip", {"4": (MONDAY, TUESDAY)},
                   {"4_1": ("4", 6, "TAB"), "4_2": ("4", 7, "AGB")})
        self.write("original/schedule_2.zip", {"4": (TUESDAY, TUESDAY)},
                   {"4_1": ("4", 6, "AB"), "4_3": ("4", 8, "AB"), "4_depot": ("4", 9, "AT")})

    def test_right_feed_matches_even_with_other_ids(self):
        self.two_archives()
        feed = self.write("feed.zip", {"both": (MONDAY, TUESDAY), "mo": (MONDAY, MONDAY),
                                       "tu": (TUESDAY, TUESDAY)},
                          {"x": ("both", "06", "AB"), "y": ("mo", "07", "AB"), "z": ("tu", "08", "AB")})
        status, output = self.compare(("published", feed))
        self.assertEqual(status, 0, output)
        self.assertIn("| 2026-12-28 Mon | 2 | 0 | 0 |", output)
        self.assertIn("| 2026-12-29 Tue | 2 | 0 | 0 |", output)
        self.assertIn("**published**: 2 of 2 days match", output)

    def test_only_errors_in_the_first_feed_are_a_failure(self):
        self.two_archives()
        right = self.write("right.zip", {"mo": (MONDAY, MONDAY), "tu": (TUESDAY, TUESDAY)},
                           {"a": ("mo", 6, "AB"), "b": ("mo", 7, "AB"),
                            "c": ("tu", 6, "AB"), "d": ("tu", 8, "AB")})
        # Merged by service ID: every trip on Monday, one of them twice, and no Tuesday.
        wrong = self.write("wrong.zip", {"4": (MONDAY, MONDAY)},
                           {"a": ("4", 6, "AB"), "b": ("4", 7, "AB"), "b2": ("4", 7, "AB"),
                            "c": ("4", 8, "AB")})
        status, output = self.compare(("published", right), ("old", wrong))
        self.assertEqual(status, 0, output)
        self.assertIn("| 2026-12-28 Mon | 2 | 0 | 0 | 0 | 2 |", output)
        self.assertIn("| 2026-12-29 Tue | 2 | 0 | 0 | 2 | 0 |", output)
        self.assertIn("| **Total** | **4** | **0** | **0** | **2** | **2** |", output)
        self.assertIn("**old**: 0 of 2 days match", output)
        status, _ = self.compare(("published", wrong), ("old", right))
        self.assertEqual(status, 1)

    def test_a_lost_copy_of_a_trip_is_missing(self):
        self.write("original/schedule_1.zip", {"4": (MONDAY, MONDAY)},
                   {"4_1": ("4", 6, "AB"), "4_2": ("4", 6, "AB")})
        feed = self.write("feed.zip", {"4": (MONDAY, MONDAY)}, {"4_1": ("4", 6, "AB")})
        status, output = self.compare(("published", feed))
        self.assertEqual(status, 1)
        self.assertIn("| 2026-12-28 Mon | 2 | 1 | 0 |", output)

    def test_dates_that_no_archive_has_are_wrong(self):
        self.write("original/schedule_1.zip", {"4": (MONDAY, MONDAY)}, {"4_1": ("4", 6, "AB")})
        feed = self.write("feed.zip", {"4": (MONDAY, TUESDAY)}, {"4_1": ("4", 6, "AB")})
        status, output = self.compare(("published", feed))
        self.assertEqual(status, 1)
        self.assertIn("| 2026-12-29 Tue | 0 | 0 | 1 |", output)
