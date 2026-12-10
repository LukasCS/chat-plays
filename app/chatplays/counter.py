"""A counter: reads votes, keeps a running count per round and choice, and never counts a vote twice or not at all.

How (MODE=exactly-once): the new counts and the note "I have read up to here" are written in ONE transaction.
After a crash at any point, either both exist or neither does, so the restarted counter continues exactly
where its memory ends. Its memory is the topic `counts`: on start it reads its partitions back.

MODE=at-least-once is the usual shortcut, kept for comparison: write the counts, then note the position.
A crash between the two counts those votes again.

The counter is crash-only: on any error it exits, and the restart is the one recovery path. CRASH_RATE makes it
kill itself at random points of the cycle, which is how the recovery path is tested.
"""
import http.server
import json
import os
import random
import socket
import threading
import time

from confluent_kafka import Consumer, KafkaError, Producer

from .common import BROKER, COUNTS, EVENTS, VOTES, parse_vote, read_all

MODE = os.environ.get("MODE", "exactly-once")
NAME = os.environ.get("NAME", socket.gethostname())
CRASH_RATE = float(os.environ.get("CRASH_RATE", "0"))
STAGES = ["after-begin", "after-produce", "after-offsets", "after-commit"]
die_at = None  # set by POST /die: the next time this stage is reached, the process ends


def crash(stage):
    """A place where the process may die without warning, like a power cut."""
    if die_at == stage or (CRASH_RATE and random.random() < CRASH_RATE / len(STAGES)):
        os._exit(137)


class Door(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        global die_at
        if self.path == "/die":
            die_at = random.choice(STAGES)
            body = json.dumps({"counter": NAME, "diesAt": die_at}).encode()
            self.send_response(200)
        else:
            body = b"{}"
            self.send_response(404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def main():
    exactly_once = MODE == "exactly-once"
    threading.Thread(target=http.server.ThreadingHTTPServer(("0.0.0.0", 8080), Door).serve_forever, daemon=True).start()

    settings = {"bootstrap.servers": BROKER, "linger.ms": 5, "enable.idempotence": True}
    if exactly_once:
        # The same name after every restart: the broker then ends whatever this counter had left open when it died.
        settings |= {"transactional.id": f"counter-{NAME}", "transaction.timeout.ms": 15000}
    producer = Producer(settings)
    if exactly_once:
        producer.init_transactions(30)

    state = {}  # (partition, round, choice) -> count, as committed
    boots = [True]  # the first assignment after the process started is a boot; later ones are only a new share-out of partitions

    consumer = Consumer({
        "bootstrap.servers": BROKER, "group.id": "counters", "group.instance.id": NAME,  # a fixed member: a restart takes its old partitions back
        "enable.auto.commit": False, "auto.offset.reset": "earliest", "isolation.level": "read_committed",
        "session.timeout.ms": 10000, "partition.assignment.strategy": "range",
    })

    def on_assign(_, partitions):
        started = time.monotonic()
        mine = [partition.partition for partition in partitions]
        state.clear()
        for message in read_all(COUNTS, mine):
            round_id, choice = (int(part) for part in message.key().decode().split(":"))
            state[(message.partition(), round_id, choice)] = int(message.value())
        note = {"who": NAME, "what": "started", "boot": boots.pop() if boots else False, "mode": MODE, "partitions": mine, "keys": len(state), "ms": round((time.monotonic() - started) * 1000), "at": time.time()}
        if exactly_once:
            producer.begin_transaction()
        producer.produce(EVENTS, value=json.dumps(note).encode())
        if exactly_once:
            producer.commit_transaction(30)
        else:
            producer.flush(30)
        print(f"counter {NAME}: {MODE}, partitions {mine}, {len(state)} counts read back in {note['ms']} ms", flush=True)

    def on_revoke(_, partitions):
        state.clear()

    consumer.subscribe([VOTES], on_assign=on_assign, on_revoke=on_revoke)
    while True:
        messages = consumer.consume(num_messages=500, timeout=0.2)
        if not messages:
            continue
        added = {}
        for message in messages:
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise SystemExit(f"counter {NAME}: {message.error()}")
            round_id, choice = parse_vote(message.value())
            key = (message.partition(), round_id, choice)
            added[key] = added.get(key, 0) + 1
        if not added:
            continue
        new = {key: state.get(key, 0) + more for key, more in added.items()}
        if exactly_once:
            producer.begin_transaction()
        crash("after-begin")
        for (partition, round_id, choice), count in new.items():
            producer.produce(COUNTS, partition=partition, key=f"{round_id}:{choice}".encode(), value=str(count).encode())
        if not exactly_once:
            producer.flush(30)
        crash("after-produce")
        positions = [position for position in consumer.position(consumer.assignment()) if position.offset >= 0]
        if exactly_once:
            producer.send_offsets_to_transaction(positions, consumer.consumer_group_metadata(), 30)
            crash("after-offsets")
            producer.commit_transaction(30)
        else:
            crash("after-offsets")
            consumer.commit(offsets=positions, asynchronous=False)
        crash("after-commit")
        state.update(new)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except Exception as error:  # crash-only: say why, exit, let the restart recover
        print(f"counter {NAME}: {type(error).__name__}: {error}", flush=True)
        os._exit(1)
