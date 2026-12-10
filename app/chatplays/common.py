"""What every part shares: topic names, the vote format, and small helpers around the Kafka client."""
import json
import os
import time
import uuid

from confluent_kafka import Consumer, TopicPartition

BROKER = os.environ.get("BROKER", "kafka:9092")
ROUND_MS = int(os.environ.get("ROUND_MS", "2000"))

VOTES = "votes"      # one record per vote. key: who voted. value: "round:choice"
COUNTS = "counts"    # the counters' memory. key: "round:choice". value: the running count for the votes partition with the same number
TRUTH = "truth"      # what was really sent. key: round. value: {"round", "sent": [up, right, down, left], "source"}
GAME = "game"        # the referee's game state after every round
EVENTS = "events"    # starts of the counters, for the judge and the log
PARTITIONS = 6
CHOICES = ["up", "right", "down", "left"]
STEP = {"up": (0, -1), "right": (1, 0), "down": (0, 1), "left": (-1, 0)}


def round_now(now_ms=None):
    """Rounds are slices of the wall clock, so nobody has to agree on a counter."""
    return int((time.time() * 1000 if now_ms is None else now_ms) // ROUND_MS)


def vote_value(round_id, choice):
    return f"{round_id}:{choice}".encode()


def parse_vote(value):
    round_id, choice = value.decode().split(":")
    return int(round_id), int(choice)


def reader(extra=None):
    """A consumer that belongs to no group and sees only what was committed."""
    return Consumer({
        "bootstrap.servers": BROKER, "group.id": f"reader-{uuid.uuid4()}", "enable.auto.commit": False,
        "isolation.level": "read_committed", "auto.offset.reset": "earliest", "enable.partition.eof": False, **(extra or {}),
    })


def read_all(topic, partitions=None, deadline_s=60):
    """Every committed record of a topic (or of some of its partitions) up to its end as of now. Yields messages."""
    consumer = reader()
    try:
        if partitions is None:
            partitions = sorted(consumer.list_topics(topic, timeout=10).topics[topic].partitions)
        ends = {}
        for partition in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            if high > low:
                ends[partition] = high
        consumer.assign([TopicPartition(topic, partition, 0) for partition in ends])
        stop = time.monotonic() + deadline_s
        while ends:
            if time.monotonic() > stop:
                raise TimeoutError(f"could not read {topic} to its end: partitions {sorted(ends)} are still held by an open transaction")
            message = consumer.poll(0.5)
            if message is not None and not message.error():
                yield message
            # The position also moves past the markers that transactions leave, which are never handed out as messages.
            for at in consumer.position([TopicPartition(topic, partition) for partition in ends]):
                if at.offset >= ends[at.partition]:
                    del ends[at.partition]
    finally:
        consumer.close()


def tally(messages):
    """Sums the counters' memory into {round: [up, right, down, left]}. The newest record of each key and partition wins."""
    latest = {}
    for message in messages:
        latest[(message.partition(), message.key())] = int(message.value())
    rounds = {}
    for (_, key), count in latest.items():
        round_id, choice = (int(part) for part in key.decode().split(":"))
        rounds.setdefault(round_id, [0, 0, 0, 0])[choice] += count
    return rounds


def truth(messages):
    """Sums what was really sent into {round: [up, right, down, left]}, plus whether the viewers said they are done."""
    rounds, ended = {}, False
    for message in messages:
        record = json.loads(message.value())
        if record.get("end"):
            ended = True
            continue
        sent = rounds.setdefault(record["round"], [0, 0, 0, 0])
        for choice, count in enumerate(record["sent"]):
            sent[choice] += count
    return rounds, ended
