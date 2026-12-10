"""Checks everything a visitor is told, against the real thing.

    python tools/see_it_run.py                                       tests, a short proof in both modes, the live game in Chrome, the recording page
    python tools/see_it_run.py https://lukascs.github.io/chat-plays/   only the published recording page

The stacks run as their own Compose projects (chatplays-prove, chatplays-check) and are removed at the end.
Needs Docker, Playwright and an installed Chrome. Exit code 1 when a check fails.
"""
import functools
import http.server
import json
import os
import pathlib
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

from playwright.sync_api import sync_playwright

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
import prove  # noqa: E402

PORT = 8143
BOARD = f"http://127.0.0.1:{PORT}"
ENV = {**os.environ, "BOARD_PORT": str(PORT)}
results = []
sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # the page's check marks must not break a Windows console


def check(name, good, detail=""):
    results.append(bool(good))
    print(("ok   " if good else "FAIL ") + name, detail, flush=True)


def compose(*args, timeout=900):
    return subprocess.run(["docker", "compose", "-p", "chatplays-check", *args], cwd=ROOT, env=ENV, capture_output=True, timeout=timeout)


def port_free(port):
    with socket.socket() as probe:
        return probe.connect_ex(("127.0.0.1", port)) != 0


def state():
    with urllib.request.urlopen(BOARD + "/api/state", timeout=5) as answer:
        return json.load(answer)


def post(path, body):
    request = urllib.request.Request(BOARD + path, data=json.dumps(body).encode(), method="POST")
    try:
        return urllib.request.urlopen(request, timeout=10).status
    except urllib.error.HTTPError as error:
        return error.code


def wait_for(test, seconds, every=1.0):
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        try:
            if test():
                return round(time.monotonic() - started, 1)
        except Exception:
            pass
        time.sleep(every)
    return None


def proofs():
    exact = prove.run("exactly-once", 40)
    check("with the transaction: every vote counted exactly once, through dozens of crashes", exact["exact"] and exact["settled"] and exact["crashes"] >= 20 and exact["sent"] > 100_000,
          f"{exact['crashes']} crashes, {exact['sent']} sent, {exact['counted']} counted")
    loose = prove.run("at-least-once", 40)
    check("without it, the same kind of crashes count votes twice (the test can tell the difference)", loose["settled"] and loose["countedTwice"] > 0 and loose["lost"] == 0 and not loose["exact"],
          f"{loose['crashes']} crashes, {loose['countedTwice']} counted twice, {loose['wrongRounds']} of {loose['rounds']} rounds wrong")


def live(p):
    browser = p.chromium.launch(channel="chrome", headless=True)
    page = browser.new_page(viewport={"width": 1100, "height": 1500})
    problems = []
    page.on("pageerror", lambda e: problems.append(str(e)))
    page.goto(BOARD)
    page.wait_for_selector("body[data-mode=live][data-ready=yes]")
    data = lambda key: page.get_attribute("body", f"data-{key}")

    check("the page says it is live and how the counters write", "Live" in page.inner_text("#mode") and "exactly-once" in page.inner_text("#mode"))
    check("the field has 96 squares, one rover and one star, and says so in words", page.locator("#field span").count() == 96 and page.locator("#field .rover").count() == 1 and page.locator("#field .star").count() == 1
          and "The rover is in column" in page.get_attribute("#field", "aria-label"), page.inner_text("#where"))
    bars = page.locator("#bars li")
    decided = page.inner_text("#decided")
    check("the last decided round shows four counts, and the one with the most votes moved the rover", bars.count() == 4 and ("stayed" in decided or (page.locator("#bars li.won").count() == 1 and page.locator("#bars li.won .name").inner_text().split()[1] in decided)), decided)
    before = page.get_attribute("#field", "aria-label")
    check("the crowd moves the rover", wait_for(lambda: page.get_attribute("#field", "aria-label") != before, 15, 0.5) is not None)

    page.locator(".votes button[data-choice=up]").focus()
    page.keyboard.press("Enter")
    check("a vote given with the keyboard is taken", wait_for(lambda: "Your vote for up is in round" in page.inner_text("#voted"), 10, 0.3) is not None, page.inner_text("#voted"))
    mine = page.inner_text("#voted").split("round ")[1][:4]

    def row(round_id):
        return page.locator("#rounds tr", has=page.locator("th", has_text=round_id))
    took = wait_for(lambda: "exact" in row(mine).inner_text(), 25, 0.5)
    check("the round with that vote is judged exact: one more was sent and one more counted", took is not None, row(mine).inner_text().replace("\t", " | ") if took else "")

    starts = int(page.get_attribute("#counters li:nth-child(1)", "data-starts"))
    page.locator("button[data-counter=a]").click()
    check("crashing counter a is confirmed with the point where it will die", wait_for(lambda: "will die at the point" in page.inner_text("#crashed"), 10, 0.3) is not None, page.inner_text("#crashed"))
    took = wait_for(lambda: int(page.get_attribute("#counters li:nth-child(1)", "data-starts")) > starts, 30, 0.5)
    check("counter a died, started again by itself and read its memory back", took is not None, f"{took} s; " + page.inner_text("#counters li:nth-child(1) .what"))
    page.locator("button[data-counter=b]").click()
    starts_b = int(page.get_attribute("#counters li:nth-child(2)", "data-starts"))
    wait_for(lambda: int(page.get_attribute("#counters li:nth-child(2)", "data-starts")) > starts_b, 30, 0.5)
    judged = int(data("judged"))
    took = wait_for(lambda: int(data("judged")) >= judged + 5, 30, 0.5)
    totals = page.inner_text("#totals").replace("\n", " ")
    check("five rounds later: nothing counted twice, nothing lost", took is not None and data("twice") == "0" and data("lost") == "0" and page.locator("#totals .good").count() == 2, totals)
    now = state()
    check("the board's own numbers agree: sent equals counted over all judged rounds", now["totals"]["sent"] == now["totals"]["counted"] > 20_000 and now["totals"]["rounds"] >= 8, json.dumps(now["totals"]))
    rounds = page.locator("#rounds tr")
    check("the table lists the last rounds, newest first, each with its result", rounds.count() >= 8 and page.locator("#rounds tr.exact").count() >= 5 and "being counted" in rounds.first.inner_text() or "exact" in rounds.first.inner_text())
    proof = page.locator("#proof tr")
    check("the measured comparison shows both ways of writing, and the one without the transaction counted twice", proof.count() == 2 and "exactly-once" in proof.nth(0).inner_text() and proof.nth(0).locator("td").nth(3).inner_text() == "0"
          and "at-least-once" in proof.nth(1).inner_text() and proof.nth(1).locator("td").nth(3).inner_text() != "0", proof.nth(1).inner_text().replace("\t", " | "))
    check("a crash order for something that is not a counter is refused, and so is a vote for a fifth direction", post("/api/crash", {"counter": "kafka"}) == 400 and post("/api/vote", {"choice": "sideways"}) == 400)
    page.screenshot(path=ROOT / "docs" / "game.png")
    page.locator("#proof-title").scroll_into_view_if_needed()
    page.locator("section", has=page.locator("#proof-title")).screenshot(path=ROOT / "docs" / "proof.png")
    check("no script errors on the live page", not problems, "; ".join(problems))
    browser.close()


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


def recording(p, url):
    browser = p.chromium.launch(channel="chrome", headless=True)
    page = browser.new_page(viewport={"width": 1100, "height": 1300})
    problems = []
    page.on("pageerror", lambda e: problems.append(str(e)))
    page.goto(url)
    page.wait_for_selector("body[data-mode=recording][data-ready=yes]")
    check("without a board the page says it plays a recording of a real run", "Recording" in page.inner_text("#mode") and "recorded on 20" in page.inner_text("#replay-about"), page.inner_text("#replay-about")[:70])
    check("the vote and crash buttons are off", page.locator(".votes button[aria-disabled=true]").count() == 4 and page.locator("#counters button[aria-disabled=true]").count() == 2)
    first = page.inner_text("#clock")
    page.wait_for_timeout(2600)
    check("it plays by itself", page.inner_text("#clock") != first, f"second {first} -> {page.inner_text('#clock')}")
    page.locator("#play").click()
    paused = page.inner_text("#clock")
    page.wait_for_timeout(1800)
    check("Pause stops it", page.inner_text("#clock") == paused and page.inner_text("#play") == "Play")
    record = json.loads(page.evaluate("fetch('recording.json').then(r => r.text())"))
    last = len(record["frames"]) - 1
    page.locator("#scrub").focus()
    page.evaluate("(i) => { const s = document.getElementById('scrub'); s.value = i; s.dispatchEvent(new Event('input', { bubbles: true })); }", last - 1)
    page.keyboard.press("ArrowRight")
    end = record["frames"][last]["totals"]
    check("the slider and the arrow keys reach the end of the run: three crashes later, still exact", page.inner_text("#clock") == str(last * 2) and page.get_attribute("body", "data-twice") == "0" and page.get_attribute("body", "data-lost") == "0"
          and end["sent"] == end["counted"] > 50_000 and "was crashed here" in page.inner_text("#crashed") and len([note for note in record["notes"] if "crashed" in note["text"]]) == 3,
          f"{end['sent']} sent, {end['counted']} counted; {page.inner_text('#crashed')[:60]}")
    check("the measured comparison is on the page", page.locator("#proof tr").count() == 2 and "Measured on 20" in page.inner_text("#proof-about"), page.inner_text("#proof-about")[:80])
    if not url.startswith("https"):
        page.screenshot(path=ROOT / "docs" / "recording.png")
    page.set_viewport_size({"width": 390, "height": 800})
    check("the page fits a phone", page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
    check("no script errors", not problems, "; ".join(problems))
    browser.close()


def main():
    url = sys.argv[1] if len(sys.argv) > 1 else None
    static = None
    started = False
    try:
        with sync_playwright() as p:
            if not url:
                check("port 8143 is free before the start", port_free(PORT))
                if not results[-1]:
                    return 1
                started = True
                built = compose("build")
                check("the image builds", built.returncode == 0, built.stderr.decode("utf-8", "replace").strip().splitlines()[-1] if built.returncode else "")
                tests = subprocess.run(["docker", "run", "--rm", "chatplays/app", "python", "-m", "unittest", "discover", "-s", "tests"], capture_output=True, timeout=120)
                said = tests.stderr.decode("utf-8", "replace").strip().splitlines()
                check("the unit tests pass inside the image", tests.returncode == 0 and said[-1] == "OK", said[-3] if len(said) > 2 else "")
                proofs()
                up = compose("up", "-d")
                check("the game's stack starts", up.returncode == 0, up.stderr.decode("utf-8", "replace").strip().splitlines()[-1] if up.returncode else "")
                took = wait_for(lambda: (lambda now: now["ok"] and now["game"] and now["totals"]["rounds"] >= 3)(state()), 120, 2)
                check("the game is going: the board has judged its first three rounds", took is not None, f"{took} s after the start")
                if took is not None:
                    live(p)
                static = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Quiet, directory=str(ROOT / "web")))
                threading.Thread(target=static.serve_forever, daemon=True).start()
            recording(p, url or f"http://127.0.0.1:{static.server_address[1]}/")
    finally:
        if static:
            static.shutdown()
        if started:
            compose("down", "-v", "--remove-orphans", timeout=300)
            print("stacks removed; port free again:", port_free(PORT))
    print(sum(results), "of", len(results))
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
