"""The referee: when a round closes, the choice with the most counted votes moves the rover one field.

It reads the counters' memory (committed records only), so it never acts on a count that could still be taken back.
"""
import json
import time

from confluent_kafka import Producer, TopicPartition

from .common import BROKER, CHOICES, COUNTS, GAME, PARTITIONS, ROUND_MS, STEP, read_all, reader, round_now

WIDTH, HEIGHT = 12, 8
GRACE_MS = 1500  # how long after its end a round may still be counted before the move is made


def star_for(score):
    """Where the next star appears: a fixed scramble of the score, so a restarted referee puts it in the same place."""
    h = (score + 1) * 2654435761 & 0xFFFFFFFF
    return [(h >> 8) % WIDTH, (h >> 20) % HEIGHT]


def new_game():
    return {"round": 0, "rover": [WIDTH // 2, HEIGHT // 2], "star": star_for(0), "score": 0, "move": None, "votes": [0, 0, 0, 0], "width": WIDTH, "height": HEIGHT}


def winner(votes):
    """The index of the choice with the most votes, or None when nobody voted or the lead is shared."""
    best = max(votes)
    return votes.index(best) if best > 0 and votes.count(best) == 1 else None


def play(game, round_id, votes):
    """Pure: the game after one round."""
    game = {**game, "round": round_id, "votes": list(votes), "rover": list(game["rover"]), "move": None}
    choice = winner(votes)
    if choice is not None:
        dx, dy = STEP[CHOICES[choice]]
        game["rover"] = [min(WIDTH - 1, max(0, game["rover"][0] + dx)), min(HEIGHT - 1, max(0, game["rover"][1] + dy))]
        game["move"] = CHOICES[choice]
    if game["rover"] == game["star"]:
        game["score"] += 1
        game["star"] = star_for(game["score"])
        if game["star"] == game["rover"]:
            game["star"] = [(game["star"][0] + 3) % WIDTH, game["star"][1]]
    return game


def main():
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})
    game = new_game()
    for message in read_all(GAME):
        game = json.loads(message.value())
    counts = reader()
    counts.assign([TopicPartition(COUNTS, partition, 0) for partition in range(PARTITIONS)])
    latest = {}
    print(f"referee: continuing after round {game['round']}, score {game['score']}", flush=True)
    while True:
        message = counts.poll(0.2)
        if message is not None and not message.error():
            round_id, choice = (int(part) for part in message.key().decode().split(":"))
            latest[(message.partition(), round_id, choice)] = int(message.value())
        closed = round_now(time.time() * 1000 - GRACE_MS) - 1
        if closed > game["round"]:
            votes = [sum(latest.get((partition, closed, choice), 0) for partition in range(PARTITIONS)) for choice in range(4)]
            game = play(game, closed, votes)
            producer.produce(GAME, value=json.dumps(game).encode())
            producer.poll(0)
            for key in [key for key in latest if key[1] < closed - 5]:
                del latest[key]


if __name__ == "__main__":
    main()
