"""Tests of everything that needs no broker: the judge's comparison, the game's rules, the crowd, the board's picture."""
import json
import unittest

from chatplays import common
from chatplays.board import World
from chatplays.judge import compare
from chatplays.referee import HEIGHT, WIDTH, new_game, play, star_for, winner
from chatplays.viewers import decide


class Message:
    """Stands in for a Kafka message."""

    def __init__(self, topic, key, value, partition=0):
        self._topic, self._key, self._value, self._partition = topic, key, value, partition

    def topic(self): return self._topic
    def key(self): return self._key.encode()
    def value(self): return self._value.encode()
    def partition(self): return self._partition


def count(partition, round_id, choice, value):
    return Message(common.COUNTS, f"{round_id}:{choice}", str(value), partition)


def sent(round_id, votes, source="viewers"):
    return Message(common.TRUTH, str(round_id), json.dumps({"round": round_id, "sent": votes, "source": source}))


class Judge(unittest.TestCase):
    def test_equal_tables_are_exact(self):
        result = compare({1: [5, 0, 2, 1], 2: [1, 1, 1, 1]}, {1: [5, 0, 2, 1], 2: [1, 1, 1, 1]})
        self.assertEqual((result["exact"], result["sent"], result["counted"], result["countedTwice"], result["lost"]), (True, 12, 12, 0, 0))

    def test_a_vote_counted_twice_and_a_lost_vote_do_not_cancel_out(self):
        result = compare({1: [5, 0, 2, 1]}, {1: [6, 0, 1, 1]})
        self.assertEqual((result["exact"], result["sent"], result["counted"]), (False, 8, 8))
        self.assertEqual((result["countedTwice"], result["lost"], result["wrongRounds"]), (1, 1, 1))

    def test_a_round_that_only_one_side_knows_is_wrong(self):
        self.assertEqual(compare({1: [1, 0, 0, 0]}, {})["lost"], 1)
        self.assertEqual(compare({}, {9: [0, 0, 3, 0]})["countedTwice"], 3)


class Memory(unittest.TestCase):
    def test_the_newest_count_of_a_key_wins_and_partitions_add_up(self):
        rounds = common.tally([count(0, 7, 1, 3), count(0, 7, 1, 8), count(4, 7, 1, 2), count(4, 7, 3, 1), count(0, 8, 0, 5)])
        self.assertEqual(rounds, {7: [0, 10, 0, 1], 8: [5, 0, 0, 0]})

    def test_what_was_sent_adds_up_over_the_crowd_and_people(self):
        rounds, ended = common.truth([sent(7, [1, 2, 3, 4]), sent(7, [0, 1, 0, 0], "human"), Message(common.TRUTH, "end", json.dumps({"end": True, "rounds": 1}))])
        self.assertEqual((rounds, ended), ({7: [1, 3, 3, 4]}, True))

    def test_a_vote_survives_the_trip_through_its_format(self):
        class Raw:
            def decode(self): return common.vote_value(898456351, 2).decode()
        self.assertEqual(common.parse_vote(Raw()), (898456351, 2))


class Game(unittest.TestCase):
    def test_the_most_votes_win_and_a_shared_lead_or_no_vote_wins_nothing(self):
        self.assertEqual(winner([3, 9, 2, 1]), 1)
        self.assertIsNone(winner([4, 4, 1, 0]))
        self.assertIsNone(winner([0, 0, 0, 0]))

    def test_the_rover_moves_one_field_and_stops_at_the_edge(self):
        game = new_game() | {"rover": [0, 0], "star": [5, 5]}
        after = play(game, 1, [0, 0, 0, 9])  # left, at the left edge
        self.assertEqual((after["rover"], after["move"]), ([0, 0], "left"))
        after = play(after, 2, [0, 9, 0, 0])
        self.assertEqual((after["rover"], after["round"], after["votes"]), ([1, 0], 2, [0, 9, 0, 0]))
        self.assertEqual(game["rover"], [0, 0])  # the old state is not changed

    def test_reaching_the_star_scores_and_a_new_star_appears_elsewhere(self):
        game = new_game() | {"rover": [4, 5], "star": [5, 5], "score": 3}
        after = play(game, 1, [0, 9, 0, 0])
        self.assertEqual(after["score"], 4)
        self.assertNotEqual(after["star"], after["rover"])
        self.assertEqual(after["star"], star_for(4) if star_for(4) != [5, 5] else [(star_for(4)[0] + 3) % WIDTH, star_for(4)[1]])

    def test_every_star_is_on_the_field(self):
        for score in range(500):
            x, y = star_for(score)
            self.assertTrue(0 <= x < WIDTH and 0 <= y < HEIGHT)


class Crowd(unittest.TestCase):
    def test_the_same_viewer_votes_the_same_way_in_the_same_round(self):
        game = {"rover": [2, 2], "star": [9, 2]}
        self.assertEqual([decide(v, 41, game) for v in range(300)], [decide(v, 41, game) for v in range(300)])

    def test_about_six_in_ten_vote_and_most_of_them_steer_towards_the_star(self):
        game = {"rover": [2, 2], "star": [9, 2]}  # the star is straight to the right
        votes = [decide(v, 41, game) for v in range(5000)]
        voted = [v for v in votes if v is not None]
        self.assertTrue(0.57 < len(voted) / 5000 < 0.63, len(voted))
        right = sum(1 for v in voted if v == common.CHOICES.index("right"))
        self.assertTrue(right / len(voted) > 0.7, right / len(voted))

    def test_without_a_game_the_votes_spread_over_all_four(self):
        voted = [v for v in (decide(v, 5, None) for v in range(4000)) if v is not None]
        for choice in range(4):
            self.assertTrue(0.2 < voted.count(choice) / len(voted) < 0.3)


class Board(unittest.TestCase):
    def world(self):
        world = World()
        world.ready = True
        for message in [sent(100, [1, 2, 3, 4]), count(0, 100, 0, 1), count(1, 100, 1, 2), count(0, 100, 2, 3), count(5, 100, 3, 4),
                        sent(101, [5, 0, 0, 0]), count(0, 101, 0, 3), count(0, 101, 0, 7),  # two too many
                        sent(104, [2, 2, 0, 0]), count(0, 104, 0, 2)]:  # still being counted
            world.take(message)
        return world

    def test_old_rounds_are_judged_and_young_ones_are_not_yet(self):
        state = self.world().state(now_ms=105 * common.ROUND_MS + 1)
        verdicts = {row["round"]: row["verdict"] for row in state["rounds"]}
        self.assertEqual(verdicts, {100: "exact", 101: "wrong", 104: "counting"})
        self.assertEqual(state["totals"], {"rounds": 2, "sent": 15, "counted": 17, "countedTwice": 2, "lost": 0})
        self.assertEqual([row["round"] for row in state["rounds"]], [104, 101, 100])  # newest first

    def test_a_count_that_is_written_again_replaces_the_old_one(self):
        world = self.world()
        world.take(count(0, 101, 0, 5))
        self.assertEqual(world.state(now_ms=105 * common.ROUND_MS)["totals"]["countedTwice"], 0)

    def test_only_boots_count_as_starts_of_a_counter(self):
        world = self.world()
        for boot in (True, False, True):
            world.take(Message(common.EVENTS, "", json.dumps({"who": "a", "what": "started", "boot": boot, "mode": "exactly-once", "keys": 12, "ms": 40, "at": 1.0})))
        counters = {counter["name"]: counter for counter in world.state()["counters"]}
        self.assertEqual((counters["a"]["starts"], counters["a"]["readBackCounts"], counters["b"]["starts"]), (2, 12, 0))


if __name__ == "__main__":
    unittest.main()
