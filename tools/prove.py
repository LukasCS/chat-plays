"""The proof: the same crowd and the same crashes, once with the transaction and once without.

    python tools/prove.py              120 rounds each (about five minutes); writes web/proof.json
    python tools/prove.py 40           a shorter run; prints only

Each run is its own Compose project (chatplays-prove), without the game and the board: viewers, two counters
that kill themselves at random points of their cycle, and at the end the judge. Removed after each run.
"""
import datetime
import json
import os
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
CRASH_RATE = 0.3
VIEWERS = 5000


def compose(env, *args, timeout=900):
    return subprocess.run(["docker", "compose", "-p", "chatplays-prove", *args], cwd=ROOT, env={**os.environ, **env}, capture_output=True, timeout=timeout)


def run(mode, rounds):
    """One run. Returns the judge's verdict as a dictionary."""
    env = {"MODE": mode, "ROUNDS": str(rounds), "ROUND_MS": "500", "CRASH_RATE": str(CRASH_RATE), "VIEWERS": str(VIEWERS)}
    compose(env, "down", "-v", "--remove-orphans")
    try:
        up = compose(env, "up", "-d", "--build", "kafka", "setup", "viewers", "counter-a", "counter-b")
        if up.returncode:
            raise RuntimeError(up.stderr.decode("utf-8", "replace")[-400:])
        judged = compose(env, "run", "--rm", "judge")
        lines = [line for line in judged.stdout.decode("utf-8", "replace").splitlines() if line.startswith("{")]
        if not lines:
            raise RuntimeError("the judge said nothing: " + judged.stderr.decode("utf-8", "replace")[-400:])
        verdict = json.loads(lines[-1])
        return {"mode": mode, "crashes": verdict["counterBoots"] - 2, **{key: verdict[key] for key in ["rounds", "sent", "counted", "countedTwice", "lost", "wrongRounds", "exact", "settled"]}}
    finally:
        compose(env, "down", "-v", "--remove-orphans")


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 120
    runs = []
    for mode in ["exactly-once", "at-least-once"]:
        result = run(mode, rounds)
        runs.append(result)
        print(f"{mode:14s} crashes {result['crashes']:4d}  sent {result['sent']:7d}  counted {result['counted']:7d}  twice {result['countedTwice']:6d}  lost {result['lost']}  rounds wrong {result['wrongRounds']}", flush=True)
    if len(sys.argv) == 1:
        proof = {"date": datetime.date.today().isoformat(), "rounds": rounds, "viewers": VIEWERS, "crashEvery": round(1 / CRASH_RATE, 1), "runs": runs}
        (ROOT / "web" / "proof.json").write_text(json.dumps(proof, indent=1) + "\n", encoding="utf-8", newline="\n")
        print("written web/proof.json")
    return 0 if runs[0]["exact"] and runs[0]["settled"] else 1


if __name__ == "__main__":
    sys.exit(main())
