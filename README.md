# Chat Plays

Five thousand simulated viewers vote every two seconds on where a rover goes. Every vote
travels through Kafka. Two counters add the votes up, and they can be crashed at any moment,
in the middle of a write: no vote is counted twice and none is lost. The claim is measured,
and the same test run without the transaction shows what goes wrong otherwise.

**A recording of a real run: https://lukascs.github.io/chat-plays/**
(the live game with working vote and crash buttons needs Docker, see below)

![The game: the field, the last decided round, and sent against counted for every round](docs/game.png)

## Measured

`python tools/prove.py`: 120 rounds of 5,000 viewers at two rounds a second, while both
counters kill themselves at random points of their cycle (on average every 3.3 batches).
Same crowd, same kind of crashes, two ways of writing:

| How the counters write | Crashes | Votes sent | Votes counted | Counted twice | Lost | Rounds wrong |
|---|---|---|---|---|---|---|
| exactly-once: counts and position in one transaction | 232 | 360,757 | 360,757 | 0 | 0 | 0 of 120 |
| at-least-once: counts first, position after | 240 | 359,921 | 410,949 | 51,028 | 0 | 100 of 120 |

(Laptop, Docker Desktop, 2026-12-10. The two runs send slightly different numbers of votes
because a round is a slice of the wall clock and the crowd's votes depend on the round.)

## Run it

Needs Docker.

```
git clone https://github.com/LukasCS/chat-plays
cd chat-plays
docker compose up -d --build
```

The game: http://127.0.0.1:8043. Vote with the four buttons; crash a counter with its button.
To see votes counted twice, start it with `MODE=at-least-once docker compose up -d` and crash
a counter a few times. Stop and remove everything: `docker compose down -v`.

## How it works

Everything is in `app/chatplays/` (Python, `confluent-kafka`), one image, one program per part:

- `viewers.py`, the crowd. All votes of a round and a note of what was sent (topic `truth`)
  are written in **one transaction**: a round exists whole or not at all.
- `counter.py`, two of them in one consumer group. A counter reads a batch of votes, then
  writes the new running counts (topic `counts`) and its read position **in one transaction**
  (`send_offsets_to_transaction`). After a crash at any point both exist or neither does.
- A counter's memory is the topic `counts` (compacted). A restarted counter reads its
  partitions of it back, about 100 counts in half a second in the game, and continues.
- `referee.py` moves the rover by the majority of each closed round. It and the board read
  committed records only (`isolation.level=read_committed`), so they never act on a count
  that is taken back.
- `judge.py` compares `truth` with `counts`, round by round and choice by choice.
- `board.py` serves the page, takes a person's vote (written like the crowd's, with its own
  note in `truth`), and passes on crash orders.

## Decisions

- **Crash-only counters.** A counter has no error handling for Kafka errors: it exits, a
  small keeper process starts it again at once, and the restart is the one recovery path.
  That path is the tested one: `CRASH_RATE` makes a counter end itself without warning
  (`os._exit`) at one of four points: after the transaction begins, after the counts are
  written, after the position is added, after the commit.
- **Truth comes from the sender, not from the counters.** The viewers' note of what they sent
  is written in the same transaction as the votes. The counters never read it.
- **Fixed group members.** Each counter has a fixed `group.instance.id` and a fixed
  `transactional.id`. A restarted counter takes its old partitions back without a new
  share-out, and the broker ends whatever it had left open.
- **State per input partition.** A count is kept per votes partition and written to the
  `counts` partition with the same number, so a counter can rebuild exactly the partitions
  it is given.
- **A comparison that can fail.** A test that only ever passes proves little. The
  at-least-once mode is the same code without the transaction, and the same judge finds tens
  of thousands of votes counted twice. The check requires both results.

## How it was checked

`python tools/see_it_run.py`, 29 checks, also run by GitHub Actions on every push:

- 16 unit tests inside the image (the judge's comparison, the game's rules, the crowd, the
  board's picture of the topics);
- a short proof in both modes (40 rounds each): exact with the transaction through 70 or
  more crashes; votes counted twice without it;
- the live game in headless Chrome: the crowd moves the rover, a vote given with the keyboard
  shows up as one more sent and one more counted in its round, both counters are crashed
  through the page and come back, and five rounds later nothing is counted twice or lost;
- the recording page: play, pause, slider with the arrow keys, phone width.

The recording on the published page is `web/recording.json`, written by
`python tools/record.py` from a real run with three crashes and one human vote. The table
above is `web/proof.json`, written by `tools/prove.py`. Neither is edited.

## Limits

- One broker, replication factor 1. Exactly-once here means across crashes of the counters,
  not across the loss of a broker or its disk.
- Exactly-once holds inside Kafka: from the votes topic to the counts topic. The referee's
  game state is written without a transaction, and a person's click that times out in the
  browser could be sent again by that person.
- The viewers are simulated: a fixed scramble decides who votes for what. No chat platform
  is connected.
- Rounds are slices of the wall clock, and a counter's memory grows by up to 24 counts a
  round. Nothing is ever removed, so this is built for sessions of hours, not weeks.
- Throughput was not the subject: about 1,500 votes a second in the game, 6,000 in the proof.
- After a crash the other counter does not take over the dead one's partitions; they wait
  the second or two until it is back. With a counter that stays dead longer than the session
  timeout (10 s) Kafka shares its partitions out again; that path is not in the checks.

MIT licence.
