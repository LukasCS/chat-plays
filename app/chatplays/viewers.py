"""The crowd: thousands of simulated viewers, each voting for a direction once a round.

All votes of a round and the note of what was sent (topic truth) are written in one transaction:
either the whole round exists or none of it. That note is what the counters are judged against.
"""
import json
import os
import sys
import time

from confluent_kafka import Producer

from .common import BROKER, CHOICES, GAME, ROUND_MS, TRUTH, VOTES, read_all, reader, round_now, truth, vote_value
from confluent_kafka import TopicPartition

VIEWERS = int(os.environ.get("VIEWERS", "5000"))
ROUNDS = int(os.environ.get("ROUNDS", "0"))  # 0 = for ever
SEED = int(os.environ.get("SEED", "7"))


def mix(viewer, round_id):
    """A fixed scramble of viewer and round: the same viewer votes the same way in the same round on every run."""
    h = (viewer * 2654435761 ^ round_id * 40503 ^ SEED * 97) & 0xFFFFFFFF
    h ^= h >> 16
    h = (h * 0x45D9F3B) & 0xFFFFFFFF
    h ^= h >> 16
    return h


def decide(viewer, round_id, game):
    """None (does not vote this round) or a choice 0..3. Six in ten vote; seven in ten of those steer towards the star."""
    h = mix(viewer, round_id)
    if h % 100 >= 60:
        return None
    if game and (h >> 8) % 100 < 70:
        dx, dy = game["star"][0] - game["rover"][0], game["star"][1] - game["rover"][1]
        good = [name for name, wanted in (("right", dx > 0), ("left", dx < 0), ("down", dy > 0), ("up", dy < 0)) if wanted]
        if good:
            return CHOICES.index(good[(h >> 16) % len(good)])
    return (h >> 16) % 4


def newest_game(consumer):
    """The last game state the referee wrote, or None."""
    low, high = consumer.get_watermark_offsets(TopicPartition(GAME, 0), timeout=5)
    if high <= low:
        return None
    consumer.assign([TopicPartition(GAME, 0, high - 1)])
    message = consumer.poll(2)
    return json.loads(message.value()) if message is not None and not message.error() else None


def main():
    producer = Producer({"bootstrap.servers": BROKER, "transactional.id": "viewers", "linger.ms": 20, "compression.type": "lz4"})
    producer.init_transactions(30)
    done, ended = truth(read_all(TRUTH))
    if ended:
        print("viewers: this run was finished before; nothing to do")
        return
    watcher = reader()
    played = len([r for r in done if True]) if ROUNDS else 0
    print(f"viewers: {VIEWERS} viewers, a round every {ROUND_MS} ms" + (f", {ROUNDS} rounds ({played} already sent)" if ROUNDS else ""), flush=True)
    while not ROUNDS or played < ROUNDS:
        round_id = round_now()
        if round_id not in done:
            game = newest_game(watcher)
            sent = [0, 0, 0, 0]
            producer.begin_transaction()
            for viewer in range(VIEWERS):
                choice = decide(viewer, round_id, game)
                if choice is None:
                    continue
                producer.produce(VOTES, key=str(viewer).encode(), value=vote_value(round_id, choice))
                sent[choice] += 1
                if viewer % 1000 == 0:
                    producer.poll(0)
            producer.produce(TRUTH, key=str(round_id).encode(), value=json.dumps({"round": round_id, "sent": sent, "source": "viewers"}).encode())
            producer.commit_transaction(30)
            done[round_id] = sent
            played += 1
        time.sleep(max(0.0, ((round_id + 1) * ROUND_MS - time.time() * 1000) / 1000))
    producer.begin_transaction()
    producer.produce(TRUTH, key=b"end", value=json.dumps({"end": True, "rounds": played}).encode())
    producer.commit_transaction(30)
    print(f"viewers: done, {played} rounds, {sum(sum(s) for s in done.values())} votes", flush=True)


if __name__ == "__main__":
    sys.exit(main())
