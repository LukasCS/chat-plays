// The page. It draws one state: from the board (live, asked every second) or from a recording of a real run.
const $ = (id) => document.getElementById(id);
const el = (tag, props = {}, ...children) => {
  const node = Object.assign(document.createElement(tag), props);
  for (const child of children) node.append(child);
  return node;
};
const n = (value) => value.toLocaleString('en-US');
const sum = (list) => list.reduce((a, b) => a + b, 0);
const ARROW = { up: '↑', right: '→', down: '↓', left: '←' };
const MODE_TEXT = { 'exactly-once': 'counts and position in one transaction', 'at-least-once': 'counts first, position after (no transaction)' };
let live = false;
let field = null;

function drawField(game) {
  if (!field || field.width !== game.width) {
    $('field').replaceChildren();
    $('field').style.setProperty('--columns', game.width);
    field = { width: game.width, cells: [] };
    for (let i = 0; i < game.width * game.height; i += 1) field.cells.push($('field').appendChild(el('span')));
  }
  field.cells.forEach((cell, i) => {
    const x = i % game.width;
    const y = Math.floor(i / game.width);
    const rover = x === game.rover[0] && y === game.rover[1];
    const star = x === game.star[0] && y === game.star[1];
    cell.className = rover ? 'rover' : star ? 'star' : '';
    cell.textContent = rover ? '▲' : star ? '★' : '';
  });
  const where = `The rover is in column ${game.rover[0] + 1}, row ${game.rover[1] + 1}. The star is in column ${game.star[0] + 1}, row ${game.star[1] + 1}. Stars collected: ${game.score}.`;
  $('field').setAttribute('aria-label', where);
  $('where').textContent = where;
}

function drawBars(state) {
  const game = state.game;
  const most = Math.max(1, ...game.votes);
  $('decided').textContent = `Round ${String(game.round).slice(-4)}: ${n(sum(game.votes))} votes counted. ${game.move ? `The rover moved ${game.move}.` : 'No single winner: the rover stayed.'}`;
  $('bars').replaceChildren(...state.choices.map((choice, i) => {
    const won = game.move === choice;
    const bar = el('span', { className: 'bar' });
    bar.style.width = `${(game.votes[i] / most) * 100}%`;
    return el('li', { className: won ? 'won' : '' },
      el('span', { className: 'name', textContent: `${ARROW[choice]} ${choice}` }),
      el('span', { className: 'track' }, bar),
      el('span', { className: 'value', textContent: n(game.votes[i]) + (won ? ' most' : '') }));
  }));
}

function drawProof(state) {
  const t = state.totals;
  const cell = (label, value, cls = '') => el('div', { className: cls }, el('dt', { textContent: label }), el('dd', { textContent: value }));
  $('totals').replaceChildren(
    cell('Rounds judged', n(t.rounds)),
    cell('Votes sent', n(t.sent)),
    cell('Votes counted', n(t.counted)),
    cell('Counted twice', n(t.countedTwice), t.countedTwice ? 'bad' : 'good'),
    cell('Lost', n(t.lost), t.lost ? 'bad' : 'good'));
  document.body.dataset.twice = String(t.countedTwice);
  document.body.dataset.lost = String(t.lost);
  document.body.dataset.judged = String(t.rounds);
  const cards = $('counters');
  state.counters.forEach((counter, i) => {
    let card = cards.children[i];
    if (!card) {
      const button = el('button', { type: 'button', textContent: `Crash counter ${counter.name}` });
      button.dataset.counter = counter.name;
      button.addEventListener('click', () => crash(counter.name));
      card = cards.appendChild(el('li', {}, el('p', { className: 'what' }), button));
    }
    card.dataset.starts = String(counter.starts);
    card.querySelector('.what').textContent = counter.starts
      ? `Counter ${counter.name} has started ${counter.starts} ${counter.starts === 1 ? 'time' : 'times'}. Last time it read ${n(counter.readBackCounts)} counts back in ${counter.readBackMs} ms.`
      : `Counter ${counter.name} has not started yet.`;
    card.querySelector('button').setAttribute('aria-disabled', String(!live));
  });
  $('rounds').replaceChildren(...state.rounds.map((round) => {
    const verdict = { exact: '✓ exact', counting: '… being counted', wrong: `✗ off by ${n(sum(round.counted) - sum(round.sent))}` }[round.verdict];
    return el('tr', { className: round.verdict },
      el('th', { scope: 'row', textContent: String(round.round).slice(-4) }),
      el('td', { className: 'n', textContent: n(sum(round.sent)) }),
      el('td', { className: 'n', textContent: n(sum(round.counted)) }),
      el('td', { textContent: verdict }),
      el('td', { textContent: round.open ? 'round still open' : !round.decided ? 'not decided yet' : round.move ? `${ARROW[round.move]} ${round.move}` : 'stayed' }));
  }));
}

function draw(state) {
  if (!state.game) return;
  drawField(state.game);
  drawBars(state);
  drawProof(state);
  for (const button of document.querySelectorAll('.votes button')) button.setAttribute('aria-disabled', String(!live));
  document.body.dataset.round = String(state.round);
  document.body.dataset.score = String(state.game.score);
  document.body.dataset.ready = 'yes';
}

const post = (path, body) => fetch(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }).then((answer) => answer.json().then((data) => ({ ok: answer.ok, data }))).catch(() => ({ ok: false, data: { error: 'the board did not answer' } }));

async function crash(counter) {
  if (!live) return;
  const { ok, data } = await post('api/crash', { counter });
  $('crashed').textContent = ok ? `Counter ${counter} will die at the point "${data.diesAt}" of its next cycle, and start again by itself.` : `That did not work: ${data.error}`;
}

for (const button of document.querySelectorAll('.votes button')) {
  button.addEventListener('click', async () => {
    if (!live) return;
    const { ok, data } = await post('api/vote', { choice: button.dataset.choice });
    $('voted').textContent = ok ? `Your vote for ${data.choice} is in round ${String(data.round).slice(-4)}. It is one of thousands.` : `That did not work: ${data.error}`;
  });
}

async function proofTable() {
  const proof = await fetch('proof.json').then((answer) => answer.json()).catch(() => null);
  if (!proof) { $('without-title').parentElement.hidden = true; return; }
  $('proof-about').textContent = `Measured on ${proof.date}: ${proof.rounds} rounds of ${n(proof.viewers)} viewers, while both counters killed themselves at random points of their cycle (on average every ${proof.crashEvery} batches).`;
  $('proof').replaceChildren(...proof.runs.map((run) => el('tr', { className: run.exact ? 'exact' : 'wrong' },
    el('th', { scope: 'row', textContent: `${run.mode}: ${MODE_TEXT[run.mode]}` }),
    ...[run.crashes, run.sent, run.counted, run.countedTwice, run.lost, run.wrongRounds].map((value) => el('td', { className: 'n', textContent: n(value) })))));
}

function replay(recording) {
  const frames = recording.frames;
  const step = recording.stepSeconds;
  const last = frames.length - 1;
  let index = 0;
  let playing = !matchMedia('(prefers-reduced-motion: reduce)').matches;
  $('replay').hidden = false;
  $('replay-about').textContent = `A real run, recorded on ${recording.recordedAt.slice(0, 10)}: ${recording.story} The live game, with working vote and crash buttons, runs on your own computer (see the link at the bottom).`;
  $('scrub').max = String(last);
  $('length').textContent = String(last * step);
  const show = () => {
    draw(frames[index]);
    $('scrub').value = String(index);
    $('clock').textContent = String(index * step);
    $('scrub').setAttribute('aria-valuetext', `second ${index * step} of ${last * step}`);
    $('crashed').textContent = recording.notes.filter((note) => note.frame <= index).map((note) => note.text).slice(-1)[0] ?? '';
  };
  const button = $('play');
  const label = () => { button.textContent = playing ? 'Pause' : 'Play'; button.setAttribute('aria-pressed', String(playing)); };
  button.addEventListener('click', () => { playing = !playing; label(); });
  $('scrub').addEventListener('input', () => { index = Number($('scrub').value); playing = false; label(); show(); });
  setInterval(() => { if (playing) { index = index >= last ? 0 : index + 1; show(); } }, recording.playEveryMs ?? 800);
  label();
  show();
}

async function begin() {
  proofTable();
  const first = await fetch('api/state').then((answer) => (answer.ok ? answer.json() : null)).catch(() => null);
  if (first && Array.isArray(first.rounds)) {
    live = true;
    $('mode').textContent = `Live: this game runs on this computer right now. The counters write "${first.mode ?? 'starting'}".`;
    draw(first);
    setInterval(async () => {
      const state = await fetch('api/state').then((answer) => answer.json()).catch(() => null);
      if (state) draw(state);
    }, 1000);
  } else {
    $('mode').textContent = 'Recording: this page has no Kafka behind it, so it plays back a real run.';
    replay(await fetch('recording.json').then((answer) => answer.json()));
  }
  document.body.dataset.mode = live ? 'live' : 'recording';
}

begin();
