"""The judge: compares what the counters counted with what was really sent, round by round and choice by choice.

It waits until the viewers have said they are done and the counts have stopped moving, then prints one JSON line.
"""
import json
import sys
import time

from .common import COUNTS, EVENTS, TRUTH, read_all, tally, truth


def compare(sent, counted):
    """Pure: the differences between two {round: [four counts]} tables."""
    over = under = 0
    wrong_rounds = []
    for round_id in sorted(set(sent) | set(counted)):
        a, b = sent.get(round_id, [0, 0, 0, 0]), counted.get(round_id, [0, 0, 0, 0])
        if a != b:
            wrong_rounds.append(round_id)
        for x, y in zip(a, b):
            over += max(0, y - x)
            under += max(0, x - y)
    return {
        "rounds": len(sent), "sent": sum(map(sum, sent.values())), "counted": sum(map(sum, counted.values())),
        "countedTwice": over, "lost": under, "wrongRounds": len(wrong_rounds), "exact": not wrong_rounds,
    }


def main():
    wait_s = float(sys.argv[1]) if len(sys.argv) > 1 else 240
    deadline = time.monotonic() + wait_s
    last, still_since = None, time.monotonic()
    while True:
        sent, ended = truth(read_all(TRUTH))
        counted = tally(read_all(COUNTS))
        result = compare(sent, counted)
        if (result["counted"], result["sent"]) != last:
            last, still_since = (result["counted"], result["sent"]), time.monotonic()
        settled = ended and result["counted"] >= result["sent"] and time.monotonic() - still_since >= 8
        if settled or time.monotonic() > deadline:
            starts = [json.loads(message.value()) for message in read_all(EVENTS)]
            result |= {"viewersDone": ended, "settled": settled, "counterBoots": sum(1 for start in starts if start.get("boot")), "modes": sorted({start["mode"] for start in starts})}
            print(json.dumps(result), flush=True)
            return 0 if settled else 2
        time.sleep(2)


if __name__ == "__main__":
    sys.exit(main())
