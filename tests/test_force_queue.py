"""Tests for force_queue.py (v1.16.0): the rest of a season is downloaded in the
order it will be watched, ahead of everything else.

SABnzbd is a fake with the rules of the real one (nzbqueue.py 5.1.3): Force lands
on top, setting the priority a job already has moves nothing, `switch` can hand a
neighbour's priority to the moved job, and any change of priority wakes up a paused
job. The tests ask in which order it would download, not which calls were made.
"""

import contextlib
import random
import unittest

import force_queue
import season_starts
from tests import test_season_start as start
from tests.test_season_fixes import BAD_ANSWERS
from tests.test_service_helpers import Answer

EARLY, LATE = "2027-03-03T10:00:00+00:00", "2027-03-03T11:00:00+00:00"


def job(nzo, episode, played=1, at=EARLY):
    return {"nzo": nzo, "episode": episode, "played": played, "played_at": at}


def carry_out(sab, moves):
    """What enforce() does with the answer of moves()."""
    for what, nzo in moves:
        if what == "force":
            sab.set_priority(nzo, 2)
        else:
            assert what == "switch", what
            sab.switch(nzo, 0)


# ------------------------------------------------------------ the fake itself
class SabRulesTests(unittest.TestCase):
    def sab(self, *jobs):
        """Jobs as they stand in the queue: "name:Priority", or "name:Priority:paused"."""
        sab = start.Sab()
        for text in jobs:
            nzo, priority, *paused = text.split(":")
            sab.jobs.append({"id": nzo, "priority": sab.RANKS[priority], "paused": bool(paused)})
        return sab

    def test_force_lands_on_top_also_of_other_forced_jobs_and_of_repair(self):
        sab = self.sab("r:Repair", "f:Force", "a:Normal", "b:Normal")
        self.assertEqual(sab.set_priority("b", 2), 0)
        self.assertEqual(sab.order(), ["b", "r", "f", "a"])

    def test_the_same_priority_moves_nothing(self):
        sab = self.sab("x:Force", "y:Force", "z:Force:paused")
        self.assertEqual((sab.set_priority("y", 2), sab.set_priority("z", 2)), (1, 2))
        self.assertEqual(sab.order(), ["x", "y"])

    def test_high_goes_below_the_other_high_ones(self):
        sab = self.sab("f:Force", "h:High", "n:Normal", "l:Low", "m:Low")
        sab.set_priority("m", 1)
        self.assertEqual(sab.order(), ["f", "h", "m", "n", "l"])

    def test_a_change_of_priority_wakes_a_paused_job(self):
        sab = self.sab("n:Normal", "p:Normal:paused")
        self.assertEqual(sab.order(), ["n"])
        sab.set_priority("p", 1)
        self.assertEqual(sab.order(), ["p", "n"])

    def test_switch(self):
        sab = self.sab("a:Force", "b:Force", "c:Force", "n:Normal")
        self.assertEqual((sab.switch("c", 0), sab.order()), (0, ["c", "a", "b", "n"]))
        self.assertEqual((sab.switch("c", 0), sab.switch("gone", 0)), (-1, -1))
        self.assertEqual(sab.look()["c"], "Force")

    def test_switch_next_to_a_repair_job_makes_it_one_too(self):
        sab = self.sab("r:Repair", "a:Force", "b:Force")
        sab.switch("b", 0)
        self.assertEqual(sab.look()["b"], "Repair")

    def test_a_paused_queue_still_downloads_what_is_forced(self):
        sab = self.sab("f:Force", "g:Force:paused", "h:High", "n:Normal")
        sab.paused = True
        self.assertEqual(sab.order(), ["f"])

    def test_the_answers(self):
        sab = self.sab("f:Force", "n:Normal")
        self.assertEqual(sab.api({"mode": "queue", "name": "priority", "value": "gone", "value2": "2"}).json(),
                         {"status": True, "position": -1})
        self.assertEqual(sab.api({"mode": "switch", "value": "n", "value2": "0"}).json(),
                         {"result": {"position": 0, "priority": 2}})
        slots = sab.api({"mode": "queue"}).json()["queue"]["slots"]
        self.assertEqual([(s["nzo_id"], s["priority"], s["status"]) for s in slots],
                         [("n", "Force", "Downloading"), ("f", "Force", "Queued")])


# -------------------------------------------------------------- the wanted order
class WantedOrderTests(unittest.TestCase):
    def check(self, wanted, *jobs):
        """Whatever order the jobs come in."""
        dice = random.Random(1)
        for _ in range(10):
            jobs = dice.sample(jobs, len(jobs))
            self.assertEqual(list(force_queue.wanted_order(jobs)), wanted.split())

    def test_one_season(self):
        self.check("e2 e3 e4 e10", job("e10", 10), job("e4", 4), job("e2", 2), job("e3", 3))
        self.check("")

    def test_the_gap_before_the_played_one_comes_last(self):
        self.check("e6 e7 e8 e2 e3 e4", *[job(f"e{n}", n, 5) for n in (2, 3, 4, 6, 7, 8)])

    def test_two_shows_take_turns_the_latest_play_first(self):
        self.check("b2 a2 b3 a3 a4", job("a2", 2), job("a3", 3), job("a4", 4), job("b2", 2, 1, LATE),
                   job("b3", 3, 1, LATE))

    def test_what_counts_is_the_distance_to_the_played_one(self):
        self.check("b8 a3 b9 a4", job("a3", 3, 1, LATE), job("a4", 4, 1, LATE), job("b8", 8, 7), job("b9", 9, 7))

    def test_gaps_wait_for_everybodys_next_episodes(self):
        self.check("a6 b2 b3 b4 a1 a2", job("a6", 6, 5, LATE), job("a1", 1, 5, LATE), job("a2", 2, 5, LATE),
                   job("b2", 2), job("b3", 3), job("b4", 4))

    def test_nothing_is_lost_and_nothing_added(self):
        dice = random.Random(2)
        for _ in range(300):
            jobs = [job(f"n{i}", dice.randint(1, 12), dice.randint(1, 12), dice.choice((EARLY, LATE)))
                    for i in range(dice.randint(0, 9))]
            self.assertEqual(sorted(force_queue.wanted_order(jobs)), sorted(j["nzo"] for j in jobs))


# ------------------------------------------------------- the way to that order
class MovesTests(unittest.TestCase):
    def random_queue(self, dice, repair=False):
        """A queue as SABnzbd can have it: made by adding, raising, dragging and pausing."""
        sab = start.Sab()
        for n in range(dice.randint(0, 12)):
            sab.add(f"j{n}", dice.choice(("Low", "Normal", "Normal", "High", "Force", "Force")))
        names = [j["id"] for j in sab.jobs]
        for _ in range(dice.randint(0, 6) if names else 0):
            if dice.random() < 0.5:
                sab.set_priority(dice.choice(names), dice.choice((-1, 0, 1, 2)))
            else:
                sab.switch(dice.choice(names), dice.randrange(len(names)))
        for j in sab.jobs:
            j["paused"] = dice.random() < 0.1
        if repair and names:
            sab.set_priority(dice.choice(names), 3)
        dice.shuffle(names)
        return sab, names[:dice.randint(0, len(names))]

    def state(self, sab, but=()):
        return [(j["id"], j["priority"], j["paused"]) for j in sab.jobs if j["id"] not in but]

    def test_thousands_of_random_queues(self):
        dice = random.Random(3)
        for n in range(4000):
            sab, wanted = self.random_queue(dice)
            before, others = self.state(sab), self.state(sab, wanted)
            paused = {j["id"] for j in sab.jobs if j["paused"]}
            todo = force_queue.moves(list(wanted), sab.slots())
            carry_out(sab, todo)
            runs, told = [w for w in wanted if w not in paused], (n, before, wanted, todo)
            self.assertEqual(sab.order()[:len(runs)], runs, told)
            self.assertTrue(all(sab.look()[w] == "Force" for w in runs), told)
            self.assertEqual(self.state(sab, wanted), others, told)      # the other jobs: untouched
            self.assertEqual({j["id"] for j in sab.jobs if j["paused"]}, paused, told)
            self.assertLessEqual(len(todo), len(wanted), told)
            self.assertEqual(list(force_queue.moves(list(wanted), sab.slots())), [], told)

    def test_with_a_repair_job_jobs_are_raised_but_never_switched(self):
        dice, seen = random.Random(4), 0
        for n in range(1500):
            sab, wanted = self.random_queue(dice, repair=True)
            repair = {j["id"] for j in sab.jobs if j["priority"] == 3}
            wanted = [w for w in wanted if w not in repair]
            before, others = self.state(sab), self.state(sab, wanted)
            fresh = [w for w in wanted if sab.look()[w] != "Force" and not sab.find(w)["paused"]]
            todo = force_queue.moves(list(wanted), sab.slots())
            told = (n, before, wanted, todo)
            self.assertEqual({what for what, _ in todo} - {"force"}, set(), told)
            carry_out(sab, todo)
            seen += len(fresh) > 1
            self.assertEqual([w for w in sab.order() if w in fresh], fresh, told)
            self.assertEqual({j["id"] for j in sab.jobs if j["priority"] == 3}, repair, told)
            self.assertTrue(all(sab.look()[w] == "Force" for w in fresh), told)
            self.assertEqual(self.state(sab, wanted), others, told)
            self.assertEqual(list(force_queue.moves(list(wanted), sab.slots())), [], told)
        self.assertGreater(seen, 100)

    def test_from_last_to_first(self):
        sab = start.Sab()
        for name in ("a", "b", "c"):
            sab.add(name)
        self.assertEqual(list(map(tuple, force_queue.moves(["a", "b", "c"], sab.slots()))),
                         [("force", "c"), ("force", "b"), ("force", "a")])

    def test_forced_jobs_are_switched(self):
        sab = start.Sab()
        for name in ("a", "b", "c"):
            sab.add(name, "Force")  # c is on top now
        carry_out(sab, force_queue.moves(["a", "b", "c"], sab.slots()))
        self.assertEqual(sab.order(), ["a", "b", "c"])

    def test_jobs_sabnzbd_does_not_have(self):
        """Sonarr lists a download that is just being unpacked; SABnzbd's queue does not."""
        sab = start.Sab()
        sab.add("b")
        sab.add("other", "Force")
        todo = list(force_queue.moves(["gone", "b"], sab.slots()))
        self.assertNotIn("gone", [nzo for _, nzo in todo])
        carry_out(sab, todo)
        self.assertEqual(sab.order(), ["b", "other"])
        for slots in (sab.slots(), []):
            self.assertEqual(list(force_queue.moves(["gone", "b"], slots)), [])
        self.assertEqual(list(force_queue.moves([], sab.slots())), [])


# ------------------------------------------------------------------ the whole step
class EnforceTests(start.StartCase):
    def setUp(self):
        super().setUp()
        self.fetching(1, 3, 4, 5, 6)

    def fetching(self, sid, *episodes, played=1, season=1, priority="force"):
        """A season somebody pressed Play on; these episodes are in SABnzbd, Normal and in this order."""
        if sid not in self.sonarr.series:
            self.show(sid)
        self.assertTrue(season_starts.claim(self.conn, sid, season, f"Example Show {sid}", "someone", priority, played))
        for i, e in self.sonarr.episodes.items():
            if (e["seriesId"], e["seasonNumber"]) == (sid, season):
                e.update(monitored=True, hasFile=e["episodeNumber"] not in episodes)
        for n in episodes:
            self.arrive(sid, season, n)

    def arrive(self, sid, season, *numbers, nzo=None, priority="Normal"):
        """A download with episodes nobody has yet."""
        nzo = nzo or f"{sid}x{season}x{numbers[0]}"
        for e in self.sonarr.episodes.values():
            if (e["seriesId"], e["seasonNumber"]) == (sid, season) and e["episodeNumber"] in numbers:
                e["hasFile"] = False
        self.sonarr.download(sid, season, numbers, nzo)
        self.sab.add(nzo, priority)

    def enforce(self, tolerate=False):
        """One pass. Returns what was sent to SABnzbd."""
        before = len(self.world.sent)
        moved = self.step("force-queue", tolerate)
        self.wait(seconds=45)
        sent = self.world.sent[before:]
        if not tolerate:  # a job that is on top already can be "moved" there for nothing
            self.assertTrue(0 < moved <= len(sent) if sent else moved == 0, (moved, sent))
        return sent

    def test_on_top_in_order_and_the_second_pass_sends_nothing(self):
        self.sab.add("film-heart", "Force")
        self.sab.add("other-high", "High")
        self.assertEqual(len(self.enforce()), 4)
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6", "film-heart", "other-high"])
        self.assertEqual((self.sab.look()["film-heart"], self.sab.look()["other-high"]), ("Force", "High"))
        self.assertEqual((self.enforce(), self.enforce()), ([], []))

    def test_what_arrives_later_takes_its_place(self):
        self.sab.remove("1x1x4")
        self.sonarr.queue = [r for r in self.sonarr.queue if r["downloadId"] != "1x1x4"]
        self.enforce()
        self.arrive(1, 1, 4)
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6"])

    def test_a_broken_download_that_comes_back_with_another_id(self):
        self.enforce()
        self.sonarr.fail("1x1x3")
        self.assertEqual(self.sab.order()[-1], "1x1x3+")
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3+", "1x1x4", "1x1x5", "1x1x6"])

    def test_somebody_forces_a_film_in_between(self):
        self.enforce()
        self.sab.add("film-heart", "Force")
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6", "film-heart"])

    def test_two_shows_and_the_latest_play_first(self):
        self.wait(minutes=5)
        self.fetching(2, 2, 3)
        self.enforce()
        # Show 2: 2 and 3 are 1 and 2 away from the played one. Show 1: 3 to 6 are 2 to 5 away.
        # Of the two that are 2 away the later play wins.
        self.assertEqual(self.sab.order(), ["2x1x2", "2x1x3", "1x1x3", "1x1x4", "1x1x5", "1x1x6"])

    def test_the_gap_before_the_played_episode(self):
        self.fetching(2, 1, 2, 4, 5, played=3)
        self.enforce()
        self.assertEqual([n for n in self.sab.order() if n[0] == "2"], ["2x1x4", "2x1x5", "2x1x1", "2x1x2"])

    def test_a_download_with_several_episodes_counts_as_its_lowest(self):
        self.fetching(2, 2, 4, 5, played=1)
        self.sab.remove("2x1x5")
        self.sonarr.queue = [r for r in self.sonarr.queue if r["downloadId"] != "2x1x5"]
        self.arrive(2, 1, 5, 3, nzo="pack")
        self.enforce()
        self.assertEqual([n for n in self.sab.order() if n[0] in "2p"], ["2x1x2", "pack", "2x1x4"])
        self.assertEqual(self.enforce(), [])

    def test_other_seasons_and_shows_are_left_alone(self):
        self.arrive(1, 2, 1)
        self.show(3)
        self.arrive(3, 1, 1, priority="High")
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6", "3x1x1", "1x2x1"])
        self.assertEqual((self.sab.look()["3x1x1"], self.sab.look()["1x2x1"]), ("High", "Normal"))

    def test_a_better_copy_of_an_episode_that_is_there_waits(self):
        """Nobody is waiting for it, so it is not forced; in a pack it does not count."""
        self.arrive(1, 1, 1)
        self.arrive(1, 1, 7, 2, nzo="pack")
        for e in self.sonarr.episodes.values():
            if (e["seriesId"], e["seasonNumber"]) == (1, 1) and e["episodeNumber"] in (1, 2):
                e["hasFile"] = True
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6", "pack", "1x1x1"])
        self.assertEqual(self.sab.look()["1x1x1"], "Normal")

    def test_a_job_somebody_paused_stays_paused(self):
        self.sab.find("1x1x4")["paused"] = True
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x5", "1x1x6"])
        self.assertTrue(self.sab.find("1x1x4")["paused"])
        self.assertEqual(self.enforce(), [])
        self.sab.find("1x1x4")["paused"] = False
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6"])

    def test_a_paused_queue_or_a_used_up_quota_does_not_stop_it(self):
        self.sab.paused = True
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6"])
        self.assertEqual(self.alerts, [])

    def test_a_full_disk(self):
        self.sab.disk_full = True
        self.arrive(1, 1, 7, priority="Force")
        for _ in range(8):
            self.assertEqual([s for s in self.enforce(tolerate=True) if s.startswith("sab queue")], [])
        self.assertEqual({n: p for n, p in self.sab.look().items() if p == "Force"}, {"1x1x7": "Force"})
        self.assertEqual(len(self.alerts), 1)
        self.assertRegex(" ".join(self.alerts[0]).lower(), "disk|space")
        self.sab.disk_full = False
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6", "1x1x7"])
        self.assertLessEqual(len(self.alerts), 2)  # it may say that it is over

    def test_a_repair_job_in_the_queue(self):
        self.enforce()
        self.arrive(1, 1, 2)
        self.sab.add("mending", "Repair")
        self.sab.switch("1x1x6", 1)
        self.sab.find("1x1x6")["priority"] = 2
        self.enforce()
        self.assertEqual((self.sab.look()["1x1x2"], self.sab.look()["mending"]), ("Force", "Repair"))
        self.assertEqual([n for n, p in self.sab.look().items() if p == "Repair"], ["mending"])
        self.assertEqual(self.enforce(), [])
        self.sab.remove("mending")
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x2", "1x1x3", "1x1x4", "1x1x5", "1x1x6"])

    def test_high_and_normal_only_raise(self):
        for priority, label in (("high", "High"), ("normal", "Normal")):
            with self.subTest(priority):
                self.move_in()
                self.sab.add("other")
                self.fetching(2, 4, 3, priority=priority)
                self.fetching(1, 6, priority=priority)
                self.arrive(1, 1, 3, priority="Low")
                self.arrive(1, 1, 4, priority="High")
                self.enforce(tolerate=True)
                self.assertEqual(self.sab.look(), {"other": "Normal", "1x1x4": "High", "1x1x3": label,
                                                   "1x1x6": label, "2x1x3": label, "2x1x4": label})
                self.assertEqual([s for s in self.world.sent if "switch" in s], [])
                self.assertEqual(self.enforce(tolerate=True), [])

    def test_high_never_lowers_what_is_forced(self):
        self.move_in()
        self.fetching(1, 3, priority="high")
        self.sab.set_priority("1x1x3", 2)
        self.assertEqual(self.enforce(), [])
        self.assertEqual(self.sab.look(), {"1x1x3": "Force"})

    def test_a_forced_season_beside_one_with_high(self):
        self.fetching(2, 3, 4, priority="high")
        self.enforce(tolerate=True)
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6", "2x1x3", "2x1x4"])
        self.assertEqual(self.sab.look()["2x1x3"], "High")

    def test_nobody_has_pressed_play(self):
        self.move_in()
        self.set_up()
        self.world.calls.clear()
        self.assertEqual((self.enforce(), self.world.calls), ([], []))

    def test_a_season_that_is_done(self):
        with self.conn:
            self.conn.execute("UPDATE season_starts SET state = 'done'")
        self.assertEqual((self.enforce(), self.world.calls), ([], []))

    def test_started_without_a_known_episode(self):
        self.fetching(2, 5, 4, 3, played=None)
        self.enforce()
        self.assertEqual([n for n in self.sab.order() if n[0] == "2"], ["2x1x3", "2x1x4", "2x1x5"])

    def test_a_long_queue_in_sonarr(self):
        self.sonarr.queue = self.sonarr.queue[:3] + [
            {"id": 9_000_000 + n, "seriesId": 777, "episodeId": 5_000_000 + n, "status": "queued", "title": "Other",
             "downloadId": f"other-{n}"} for n in range(450)] + self.sonarr.queue[3:]
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6"])

    def test_dry_run_only_talks(self):
        before, jobs = self.dump(), [dict(j) for j in self.sab.jobs]
        with self.dry():
            for _ in range(3):
                self.step("force-queue")
        self.assertEqual((self.world.sent, self.sab.jobs, self.dump()), ([], jobs, before))
        self.assertTrue(self.said("DRY RUN"))
        self.assertEqual(len(self.enforce()), 4)

    def test_dry_run_with_a_full_disk_sends_no_alert(self):
        self.sab.disk_full = True
        with self.dry():
            self.step("force-queue")
        self.assertEqual(self.alerts, [])

    def test_unreadable_queues_change_nothing(self):
        for bad in BAD_ANSWERS:
            with self.subTest(bad), self.world.broken("GET", "/queue", bad), \
                    self.world.broken("GET", "/queue/details", bad):
                self.assertEqual(self.enforce(tolerate=True), [])
        for bad in BAD_ANSWERS:
            with self.subTest(bad, service="sabnzbd"), self.world.broken("GET", "/api", bad):
                self.assertEqual(self.enforce(tolerate=True), [])
        self.assertEqual(len(self.enforce()), 4)

    def test_sabnzbd_away_and_back(self):
        self.sab.down = True
        for _ in range(3):
            self.enforce(tolerate=True)
        self.assertEqual((self.starts(), self.alerts), ({(1, 1): "fetching"}, []))
        self.sab.down = False
        self.enforce()
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6"])

    def test_a_job_that_ends_while_the_others_are_moved(self):
        def gone(call):
            if call.service == "sabnzbd" and call.query.get("mode") == "queue" and "name" not in call.query:
                self.world.after = None
                self.sab.remove("1x1x5")

        self.world.after = gone
        self.enforce(tolerate=True)
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x6"])
        self.assertEqual(self.enforce(tolerate=True), [])

    def test_the_connection_of_the_loop_is_used(self):
        self.enforce()
        self.assertEqual({c.session is self.session for c in self.world.calls}, {True})

    def test_an_end_at_every_request(self):
        """Killed, refused or too slow: the next pass has it right."""
        for how in ("killed before", "killed after", "refused", "time is up"):
            for at in range(1, 5):
                with self.subTest(how, at=at):
                    self.move_in()
                    self.fetching(1, 5, 3, 6, 4)
                    self.sab.set_priority("1x1x6", 2)
                    self.sab.set_priority("1x1x4", 2)
                    self.sab.add("film-heart", "Force")
                    count = [0]

                    def hook(call, before):
                        if not self.world.changes(call) or before == how.endswith("after"):
                            return None
                        count[0] += 1
                        if how == "refused" and count[0] >= at:
                            return Answer(500, {})
                        if count[0] == at and how == "time is up":
                            self.clock.advance(seconds=21)
                        elif count[0] == at:
                            raise start.Killed()
                        return None

                    self.world.before = lambda call: hook(call, True)
                    self.world.after = lambda call: hook(call, False)
                    with contextlib.suppress(start.Killed):
                        self.enforce(tolerate=True)
                    self.assertGreaterEqual(count[0], at)
                    self.world.before = self.world.after = None
                    if how.startswith("killed"):
                        self.restart()
                    self.enforce(tolerate=True)
                    self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6", "film-heart"])
                    self.assertEqual(self.enforce(tolerate=True), [])


if __name__ == "__main__":
    unittest.main()
