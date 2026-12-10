"""Keeps one program running: starts it again at once whenever it ends. Used for the counters, which are crash-only.

    python -m chatplays.keeper chatplays.counter
"""
import signal
import subprocess
import sys
import time


def main():
    module = sys.argv[1]
    child = None
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True
        if child and child.poll() is None:
            child.terminate()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    while not stopping:
        started = time.monotonic()
        child = subprocess.Popen([sys.executable, "-m", module])
        code = child.wait()
        if stopping:
            break
        print(f"keeper: {module} ended with code {code}; starting it again", flush=True)
        if time.monotonic() - started < 0.5:
            time.sleep(0.5)  # never a tight loop when it cannot start at all


if __name__ == "__main__":
    main()
