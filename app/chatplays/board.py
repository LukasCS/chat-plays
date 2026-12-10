"""The board: the page's server.

    GET  /api/state    the game, the last rounds (sent against counted), the totals and the counters' restarts
    POST /api/vote     {"choice": "up"}: your own vote, written like every other vote
    POST /api/crash    {"counter": "a"}: tells that counter to die at a random point of its cycle

It keeps its picture of the world by reading four topics from their start, committed records only.
"""
import http.server
import json
import os
import pathlib
import threading
import time
import urllib.request

from confluent_kafka import Producer, TopicPartition

from .common import BROKER, CHOICES, COUNTS, EVENTS, GAME, PARTITIONS, ROUND_MS, TRUTH, VOTES, reader, round_now, vote_value

WEB = pathlib.Path(os.environ.get("WEB", "/web"))
COUNTERS = [name for name in os.environ.get("COUNTERS", "a,b").split(",") if name]
SETTLE_ROUNDS = 3  # a round is judged once it is this many rounds old; before that the counters may still be catching up
TYPES = {".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml", ".json": "application/json"}


class World:
    """What the topics say, kept up to date by one reading thread."""

    def __init__(self):
        self.lock = threading.Lock()
        self.sent = {}       # round -> [4]
        self.counted = {}    # round -> [4]
        self.latest = {}     # (partition, key) -> count
        self.game = None
        self.moves = {}      # round -> move or None
        self.starts = []     # counter starts, oldest first
        self.ready = False

    def take(self, message):
        topic = message.topic()
        with self.lock:
            if topic == TRUTH:
                record = json.loads(message.value())
                if "sent" in record:
                    row = self.sent.setdefault(record["round"], [0, 0, 0, 0])
                    for choice, count in enumerate(record["sent"]):
                        row[choice] += count
            elif topic == COUNTS:
                key = (message.partition(), message.key())
                count = int(message.value())
                round_id, choice = (int(part) for part in message.key().decode().split(":"))
                self.counted.setdefault(round_id, [0, 0, 0, 0])[choice] += count - self.latest.get(key, 0)
                self.latest[key] = count
            elif topic == GAME:
                self.game = json.loads(message.value())
                self.moves[self.game["round"]] = self.game["move"]
            elif topic == EVENTS:
                self.starts.append(json.loads(message.value()))

    def follow(self):
        consumer = reader()
        consumer.assign([TopicPartition(topic, partition, 0) for topic, count in ((TRUTH, 1), (GAME, 1), (EVENTS, 1), (COUNTS, PARTITIONS)) for partition in range(count)])
        quiet = 0
        while True:
            message = consumer.poll(0.3)
            if message is None or message.error():
                quiet += 1
                self.ready = self.ready or quiet >= 3
                continue
            quiet = 0
            self.take(message)

    def state(self, now_ms=None):
        current = round_now(now_ms)
        with self.lock:
            rounds = []
            totals = {"rounds": 0, "sent": 0, "counted": 0, "countedTwice": 0, "lost": 0}
            for round_id in sorted(set(self.sent) | set(self.counted)):
                sent, counted = self.sent.get(round_id, [0, 0, 0, 0]), self.counted.get(round_id, [0, 0, 0, 0])
                settled = round_id <= current - SETTLE_ROUNDS
                if settled:
                    totals["rounds"] += 1
                    totals["sent"] += sum(sent)
                    totals["counted"] += sum(counted)
                    totals["countedTwice"] += sum(max(0, c - s) for s, c in zip(sent, counted))
                    totals["lost"] += sum(max(0, s - c) for s, c in zip(sent, counted))
                if round_id >= current - 9:
                    verdict = "exact" if sent == counted else "wrong" if settled else "counting"
                    rounds.append({"round": round_id, "sent": sent, "counted": counted, "verdict": verdict, "move": self.moves.get(round_id), "decided": round_id in self.moves, "open": round_id >= current})
            counters = []
            for name in COUNTERS:
                mine = [start for start in self.starts if start["who"] == name and start.get("boot")]
                counters.append({"name": name, "starts": len(mine), "mode": mine[-1]["mode"] if mine else None,
                                 "lastStartAt": mine[-1]["at"] if mine else None, "readBackMs": mine[-1]["ms"] if mine else None, "readBackCounts": mine[-1]["keys"] if mine else None})
            return {
                "ok": self.ready, "at": time.time() if now_ms is None else now_ms / 1000, "round": current, "roundMs": ROUND_MS, "choices": CHOICES,
                "game": self.game, "rounds": rounds[::-1], "totals": totals, "counters": counters,
                "mode": next((counter["mode"] for counter in counters if counter["mode"]), None),
            }


def main():
    world = World()
    threading.Thread(target=world.follow, daemon=True).start()
    producer = Producer({"bootstrap.servers": BROKER, "transactional.id": "board"})
    producer.init_transactions(30)
    writing = threading.Lock()

    def vote(choice):
        """One human vote: the vote and the note that it was sent, in one transaction, like the crowd's."""
        round_id = round_now()
        sent = [0, 0, 0, 0]
        sent[choice] = 1
        with writing:
            producer.begin_transaction()
            producer.produce(VOTES, key=f"human-{time.time_ns()}".encode(), value=vote_value(round_id, choice))
            producer.produce(TRUTH, key=str(round_id).encode(), value=json.dumps({"round": round_id, "sent": sent, "source": "human"}).encode())
            producer.commit_transaction(15)
        return round_id

    class Handler(http.server.BaseHTTPRequestHandler):
        def answer(self, status, body, kind="application/json"):
            data = body if isinstance(body, bytes) else json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/api/state":
                return self.answer(200, world.state())
            name = "index.html" if self.path == "/" else self.path.lstrip("/")
            file = WEB / name
            if file.parent == WEB and file.is_file():
                return self.answer(200, file.read_bytes(), TYPES.get(file.suffix, "application/octet-stream"))
            return self.answer(404, {"error": "not found"})

        def do_POST(self):
            try:
                body = json.loads(self.rfile.read(min(int(self.headers.get("Content-Length") or 0), 2000)) or b"{}")
            except ValueError:
                return self.answer(400, {"error": "not JSON"})
            if self.path == "/api/vote":
                if body.get("choice") not in CHOICES:
                    return self.answer(400, {"error": f"choice is one of: {', '.join(CHOICES)}"})
                return self.answer(200, {"round": vote(CHOICES.index(body["choice"])), "choice": body["choice"]})
            if self.path == "/api/crash":
                # Only the counters named at start: the name becomes a host name.
                if body.get("counter") not in COUNTERS:
                    return self.answer(400, {"error": f"counter is one of: {', '.join(COUNTERS)}"})
                try:
                    with urllib.request.urlopen(urllib.request.Request(f"http://counter-{body['counter']}:8080/die", method="POST"), timeout=3) as reply:
                        return self.answer(200, json.loads(reply.read()))
                except OSError:
                    return self.answer(502, {"error": f"counter {body['counter']} did not answer; it may be restarting"})
            return self.answer(404, {"error": "not found"})

        def log_message(self, *args):
            pass

    print("board: listening on 8080", flush=True)
    http.server.ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()


if __name__ == "__main__":
    main()
