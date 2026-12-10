"""Records a real run of the game for the page that has no Kafka behind it.

    docker compose up -d --build
    python tools/record.py              (about 100 seconds; writes web/recording.json)

It reads the board's state every two seconds, crashes the counters three times and votes once. Nothing is made up.
"""
import json
import pathlib
import sys
import time
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8043"
STEP = 2
FRAMES = 46
OUT = pathlib.Path(__file__).resolve().parent.parent / "web" / "recording.json"
PLAN = {6: ("crash", "a"), 12: ("vote", "up"), 18: ("crash", "b"), 28: ("crash", "a")}


def get():
    with urllib.request.urlopen(BASE + "/api/state", timeout=5) as answer:
        return json.load(answer)


def post(path, body):
    request = urllib.request.Request(BASE + path, data=json.dumps(body).encode(), method="POST")
    with urllib.request.urlopen(request, timeout=10) as answer:
        return json.load(answer)


def main():
    deadline = time.time() + 120
    while True:
        state = get()
        if state["ok"] and state["game"] and state["totals"]["rounds"] >= 3:
            break
        if time.time() > deadline:
            sys.exit("the game did not get going within two minutes")
        time.sleep(2)
    frames, notes = [], []
    tick = time.monotonic()
    for index in range(FRAMES):
        if index in PLAN:
            what, arg = PLAN[index]
            if what == "crash":
                said = post("/api/crash", {"counter": arg})
                notes.append({"frame": index, "text": f"Counter {arg} was crashed here, at the point \"{said['diesAt']}\" of its cycle. It started again by itself."})
            else:
                said = post("/api/vote", {"choice": arg})
                notes.append({"frame": index, "text": f"One vote by a person for {arg} was added to round {str(said['round'])[-4:]}."})
            print(f"{index * STEP:3d} s  {notes[-1]['text']}")
        frames.append(get())
        tick += STEP
        time.sleep(max(0, tick - time.monotonic()))
    last = frames[-1]
    recording = {
        "recordedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(frames[0]["at"])), "stepSeconds": STEP, "playEveryMs": 800,
        "story": "the crowd steers the rover to the stars while the counters are crashed three times and one person votes.",
        "frames": frames, "notes": notes,
    }
    OUT.write_text(json.dumps(recording, separators=(",", ":")) + "\n", encoding="utf-8", newline="\n")
    print(f"{len(frames)} frames, {OUT.stat().st_size // 1024} kB; at the end: {last['totals']}, starts {[c['starts'] for c in last['counters']]}, score {last['game']['score']}")


if __name__ == "__main__":
    main()
