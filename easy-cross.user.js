// ==UserScript==
// @name         Easy Cross
// @namespace    https://wastyk.github.io/easy-cross/
// @version      1.4.0
// @description  A roomy, phone-friendly solving screen for Cross with Friends, plus a one-tap picker for the day's NYT and LA Times puzzles.
// @match        https://www.crosswithfriends.com/*
// @match        https://crosswithfriends.com/*
// @run-at       document-start
// @grant        none
// @inject-into  page
// @sandbox      raw
// @downloadURL  https://wastyk.github.io/easy-cross/easy-cross.user.js
// @updateURL    https://wastyk.github.io/easy-cross/easy-cross.user.js
// ==/UserScript==

/*
 * How it works
 * ------------
 * Cross with Friends keeps every game in sync over one socket.io connection.
 * This script watches that connection (it never opens its own), rebuilds the
 * puzzle from the same events the site uses, and draws its own solving screen
 * on top. Letters typed here are sent as the same "updateCell" events the site
 * sends, so the site's own board, friends in the game, and the saved game all
 * stay in step. Close the screen at any time to get the classic view back.
 */
(function () {
  'use strict';
  if (window.__easyCross) return;
  window.__easyCross = true;

  // ---------- small helpers ----------
  const store = {
    get(k, d) { try { const v = localStorage.getItem('easycross:' + k); return v == null ? d : JSON.parse(v); } catch (e) { return d; } },
    set(k, v) { try { localStorage.setItem('easycross:' + k, JSON.stringify(v)); } catch (e) { /* private mode */ } },
  };
  const uuid = () => (crypto.randomUUID ? crypto.randomUUID() : 'ec-' + Date.now().toString(36) + Math.random().toString(36).slice(2));
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (ch) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]));
  const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const gidFromPath = () => { const m = /\/game\/([^/?#]+)/.exec(location.pathname); return m ? decodeURIComponent(m[1]) : null; };

  // ---------- 1. watch the site's game connection ----------
  const net = { ws: null, ack: 900000, me: { id: null, color: null }, gid: null };
  let game = null;
  const seen = new Set();

  const NativeWS = window.WebSocket;
  class WatchedSocket extends NativeWS {
    constructor(url, protocols) {
      super(url, protocols);
      if (String(url).includes('/socket.io/')) watch(this);
    }
  }
  window.WebSocket = WatchedSocket;

  function watch(ws) {
    net.ws = ws;
    try { net.host = new URL(ws.url).host; } catch (e) { /* keep default */ }
    ws.addEventListener('message', (e) => { if (typeof e.data === 'string') inbound(e.data); });
    const send = ws.send;
    ws.send = function (d) {
      try { if (typeof d === 'string') outbound(d); } catch (err) { /* never block the site */ }
      return send.call(this, d);
    };
    ws.addEventListener('close', () => { if (net.ws === ws) net.ws = null; });
  }

  // socket.io frames look like 42["event",payload] or 43<ackId>[result]
  function parseFrame(frame) {
    const m = /^4([23])(\d*)(\[[\s\S]*)$/.exec(frame);
    if (!m) return null;
    try { return { kind: m[1], data: JSON.parse(m[3]) }; } catch (e) { return null; }
  }

  function inbound(frame) {
    const p = parseFrame(frame);
    if (!p) return;
    if (p.kind === '2' && p.data[0] === 'game_event' && p.data[1]) {
      applyEvent(p.data[1]);
      queueRender();
    } else if (p.kind === '3' && Array.isArray(p.data[0]) && p.data[0][0] && p.data[0][0].type === 'create') {
      loadEvents(p.data[0]);
    }
  }

  function outbound(frame) {
    const p = parseFrame(frame);
    if (!p || p.kind !== '2') return;
    const [name, payload] = p.data;
    if (name === 'sync_all_game_events' && typeof payload === 'string') net.gid = payload;
    if (name === 'game_event' && payload && payload.event) {
      if (payload.gid) net.gid = payload.gid;
      const ev = payload.event;
      const id = ev.params && ev.params.id;
      if (id && /^(updateDisplayName|updateColor|updateCursor|updateCell)$/.test(ev.type)) net.me.id = id;
      if (ev.type === 'updateColor' && ev.params.color) net.me.color = ev.params.color;
    }
  }

  function emit(type, params) {
    const gid = net.gid || gidFromPath();
    const ws = net.ws;
    if (!ws || ws.readyState !== 1 || !gid) { toast('Reconnecting to the game, try again in a moment'); return false; }
    const event = { timestamp: Date.now(), type, params, id: uuid() };
    applyEvent(event); // show it right away; the server's echo is skipped by id
    ws.send('42' + (net.ack++) + JSON.stringify(['game_event', { event, gid }]));
    queueRender();
    return true;
  }

  function requestSync() {
    const gid = gidFromPath();
    if (net.ws && net.ws.readyState === 1 && gid) net.ws.send('42' + (net.ack++) + JSON.stringify(['sync_all_game_events', gid]));
  }

  // Backup: if the site's own connection wasn't seen (the add-on started late, or the
  // site fell back to long-polling), join the game on a connection of our own.
  let own = null;
  function connectOwn() {
    const gid = gidFromPath();
    if (own || game || !gid) return;
    const ws = new NativeWS('wss://' + (net.host || 'downforacross-com.onrender.com') + '/socket.io/?EIO=4&transport=websocket');
    own = ws;
    let joinAck = null;
    ws.addEventListener('message', (e) => {
      const d = String(e.data);
      if (d === '2') { ws.send('3'); return; }
      if (d[0] === '0') { ws.send('40'); return; }
      if (d.startsWith('40')) {
        net.ws = ws;
        net.gid = gid;
        joinAck = net.ack++;
        ws.send('42' + joinAck + JSON.stringify(['join_game', gid]));
        return;
      }
      if (joinAck !== null && d.startsWith('43' + joinAck + '[')) {
        joinAck = null; // joined: now ask for the game so far
        ws.send('42' + (net.ack++) + JSON.stringify(['sync_all_game_events', gid]));
        return;
      }
      inbound(d);
    });
    ws.addEventListener('close', () => { if (own === ws) own = null; if (net.ws === ws) net.ws = null; });
  }
  function dropOwn() { if (own) { const ws = own; own = null; if (net.ws === ws) net.ws = null; ws.close(); } }

  function myId() {
    if (net.me.id) return net.me.id;
    try { return localStorage.getItem('dfac-id') || 'easy-cross'; } catch (e) { return 'easy-cross'; }
  }
  function myColor() {
    if (net.me.color) return net.me.color;
    try { return localStorage.getItem('user_color') || 'hsl(210,80%,55%)'; } catch (e) { return 'hsl(210,80%,55%)'; }
  }

  // ---------- 2. rebuild the game from its events ----------
  function loadEvents(events) {
    game = null;
    seen.clear();
    for (const ev of events) applyEvent(ev);
    if (game) onGameLoaded();
  }

  function applyEvent(ev) {
    if (!ev || !ev.type) return;
    if (ev.id) { if (seen.has(ev.id)) return; seen.add(ev.id); }
    const p = ev.params || {};
    if (ev.type === 'create') { createGame(p); return; }
    if (!game) return;
    const at = (r, c) => game.grid[r] && game.grid[r][c];
    switch (ev.type) {
      case 'updateCell': {
        const cell = at(p.cell.r, p.cell.c);
        if (!cell || game.solved || cell.good) break;
        cell.value = p.value || '';
        cell.bad = false;
        cell.pencil = !!p.pencil;
        if (p.autocheck) check([p.cell]);
        break;
      }
      case 'check': check(p.scope || []); break;
      case 'reveal':
        for (const { r, c } of p.scope || []) {
          const cell = at(r, c);
          if (!cell) continue;
          const sol = game.solution[r][c];
          cell.revealed = cell.revealed || cell.value !== sol;
          Object.assign(cell, { value: sol, good: true, bad: false, pencil: false });
        }
        break;
      case 'reset':
        if (game.solved && !p.force) break;
        for (const { r, c } of p.scope || []) {
          const cell = at(r, c);
          if (cell) Object.assign(cell, { value: '', good: false, bad: false, revealed: false, pencil: false });
        }
        break;
      case 'updateCursor':
        if (p.id && p.cell) game.cursors[p.id] = { r: p.cell.r, c: p.cell.c, t: p.timestamp || ev.timestamp || Date.now() };
        break;
      case 'updateColor': (game.users[p.id] = game.users[p.id] || {}).color = p.color; break;
      case 'updateDisplayName': (game.users[p.id] = game.users[p.id] || {}).name = p.displayName; break;
      case 'markSolved': game.solved = true; break;
      case 'unmarkSolved': game.solved = false; break;
      default: break;
    }
  }

  function check(scope) {
    for (const { r, c } of scope) {
      const cell = game.grid[r] && game.grid[r][c];
      if (!cell || cell.black) continue;
      const sol = game.solution[r][c];
      cell.good = cell.value !== '' && cell.value === sol;
      cell.bad = cell.value !== '' && cell.value !== sol;
      cell.pencil = false;
    }
  }

  function createGame(p) {
    const g = p.game || {};
    const grid = (g.grid || [[{}]]).map((row) => row.map((c) => ({
      black: !!c.black, number: c.number || null, value: c.value || '',
      good: !!c.good, bad: !!c.bad, revealed: !!c.revealed, pencil: !!c.pencil,
    })));
    const rows = grid.length, cols = grid[0].length;
    game = {
      pid: p.pid, info: g.info || {}, grid, rows, cols,
      solution: g.solution || [],
      clues: { across: (g.clues && g.clues.across) || [], down: (g.clues && g.clues.down) || [] },
      circles: new Set((g.circles || []).map(Number)),
      shades: new Set((g.shades || []).map(Number)),
      cursors: {}, users: {}, solved: !!g.solved,
    };
    buildWords();
  }

  function buildWords() {
    const { grid, rows, cols } = game;
    const open = (r, c) => r >= 0 && c >= 0 && r < rows && c < cols && !grid[r][c].black;
    const words = [];
    const at = grid.map((row) => row.map(() => ({})));
    for (const dir of ['across', 'down']) {
      const [dr, dc] = dir === 'across' ? [0, 1] : [1, 0];
      for (let r = 0; r < rows; r++) {
        for (let c = 0; c < cols; c++) {
          if (!open(r, c) || open(r - dr, c - dc)) continue;
          const num = grid[r][c].number;
          const clue = num != null ? game.clues[dir][num] : null;
          if (!open(r + dr, c + dc) && !clue) continue; // a lone square with no clue
          const cells = [];
          for (let rr = r, cc = c; open(rr, cc); rr += dr, cc += dc) cells.push([rr, cc]);
          const w = { dir, num, cells, clue: clue || '', i: words.length };
          words.push(w);
          for (const [a, b] of cells) at[a][b][dir] = w;
        }
      }
    }
    game.words = words;
    game.at = at;
    game.lists = { across: words.filter((w) => w.dir === 'across'), down: words.filter((w) => w.dir === 'down') };
  }

  // ---------- 3. solving logic ----------
  const ui = {
    r: 0, c: 0, dir: 'across', pencil: false, rebus: null,
    zoom: 1, panX: 0, panY: 0, open: false, follow: true, mapOpen: false,
    keys: store.get('keys', null), // null = decide by device
    gid: null, wasSolved: false,
  };

  const cellAt = (r, c) => game.grid[r][c];
  const isOpen = (r, c) => r >= 0 && c >= 0 && r < game.rows && c < game.cols && !cellAt(r, c).black;
  const filled = (r, c) => cellAt(r, c).value !== '';
  const locked = (r, c) => cellAt(r, c).good;
  function curWord() {
    const here = game.at[ui.r][ui.c];
    return here[ui.dir] || here[ui.dir === 'across' ? 'down' : 'across'];
  }
  const indexIn = (w, r, c) => w.cells.findIndex(([a, b]) => a === r && b === c);
  const wordFull = (w) => w.cells.every(([r, c]) => filled(r, c));

  function select(r, c, dir) {
    if (!isOpen(r, c)) return;
    ui.r = r; ui.c = c;
    if (dir) ui.dir = dir;
    if (!game.at[r][c][ui.dir]) ui.dir = ui.dir === 'across' ? 'down' : 'across';
    ui.rebus = null;
    ui.follow = true;
    sendCursor();
    savePos();
    queueRender();
  }

  let cursorTimer = 0;
  function sendCursor() {
    clearTimeout(cursorTimer);
    cursorTimer = setTimeout(() => {
      if (net.ws && net.ws.readyState === 1) emit('updateCursor', { timestamp: Date.now(), cell: { r: ui.r, c: ui.c }, id: myId() });
    }, 250);
  }

  function savePos() { if (ui.gid) store.set('pos:' + ui.gid, [ui.r, ui.c, ui.dir]); }

  function setCell(r, c, value) {
    if (locked(r, c) || game.solved) return;
    emit('updateCell', { cell: { r, c }, value, color: myColor(), pencil: ui.pencil && value !== '', id: myId(), autocheck: false });
  }

  function typeLetter(ch) {
    if (!game) return;
    if (ui.rebus !== null) { ui.rebus = (ui.rebus + ch).slice(0, 10); queueRender(); return; }
    const w = curWord();
    const wasFull = wordFull(w);
    setCell(ui.r, ui.c, ch);
    advanceFrom(w, wasFull);
  }

  function advanceFrom(w, wasFull) {
    const i = indexIn(w, ui.r, ui.c);
    if (wasFull) {
      if (i < w.cells.length - 1) return select(...w.cells[i + 1]);
      return jumpWord(1);
    }
    for (let j = i + 1; j < w.cells.length; j++) if (!filled(...w.cells[j])) return select(...w.cells[j]);
    for (let j = 0; j < i; j++) if (!filled(...w.cells[j])) return select(...w.cells[j]);
    jumpWord(1);
  }

  function backspace() {
    if (!game) return;
    if (ui.rebus !== null) { ui.rebus = ui.rebus.slice(0, -1); queueRender(); return; }
    if (filled(ui.r, ui.c) && !locked(ui.r, ui.c)) { setCell(ui.r, ui.c, ''); return; }
    const w = curWord();
    const i = indexIn(w, ui.r, ui.c);
    let target;
    if (i > 0) target = w.cells[i - 1];
    else {
      const list = game.words;
      const prev = list[(w.i - 1 + list.length) % list.length];
      ui.dir = prev.dir;
      target = prev.cells[prev.cells.length - 1];
    }
    select(target[0], target[1]);
    if (filled(ui.r, ui.c) && !locked(ui.r, ui.c)) setCell(ui.r, ui.c, '');
  }

  function jumpWord(step) {
    const list = game.words;
    const w = curWord();
    const allFull = list.every(wordFull);
    let k = w.i;
    for (let n = 0; n < list.length; n++) {
      k = (k + step + list.length) % list.length;
      if (allFull || !wordFull(list[k])) break;
    }
    goWord(list[k]);
  }

  function goWord(w) {
    const empty = w.cells.find(([r, c]) => !filled(r, c));
    const [r, c] = empty || w.cells[0];
    ui.dir = w.dir;
    select(r, c, w.dir);
  }

  function arrow(dr, dc) {
    const want = dr === 0 ? 'across' : 'down';
    if (ui.dir !== want && game.at[ui.r][ui.c][want]) { ui.dir = want; ui.rebus = null; queueRender(); return; }
    let r = ui.r + dr, c = ui.c + dc;
    while (r >= 0 && c >= 0 && r < game.rows && c < game.cols) {
      if (isOpen(r, c)) return select(r, c);
      r += dr; c += dc;
    }
  }

  function toggleDir() {
    const other = ui.dir === 'across' ? 'down' : 'across';
    if (game.at[ui.r][ui.c][other]) { ui.dir = other; ui.follow = true; queueRender(); savePos(); }
  }

  function toggleRebus() {
    if (ui.rebus === null) { ui.rebus = cellAt(ui.r, ui.c).value || ''; queueRender(); return; }
    const v = ui.rebus.toUpperCase();
    ui.rebus = null;
    if (v) { const w = curWord(); const wasFull = wordFull(w); setCell(ui.r, ui.c, v); advanceFrom(w, wasFull); }
    else queueRender();
  }

  function scope(kind) {
    if (kind === 'square') return [{ r: ui.r, c: ui.c }];
    if (kind === 'word') return curWord().cells.map(([r, c]) => ({ r, c }));
    const all = [];
    for (let r = 0; r < game.rows; r++) for (let c = 0; c < game.cols; c++) if (isOpen(r, c)) all.push({ r, c });
    return all;
  }

  function isSolved() {
    for (let r = 0; r < game.rows; r++) {
      for (let c = 0; c < game.cols; c++) {
        if (!isOpen(r, c)) continue;
        if (cellAt(r, c).value !== game.solution[r][c]) return false;
      }
    }
    return true;
  }

  // ---------- 4. the solving screen ----------
  const CSS = `
  .ec{--bg:#fff;--ink:#111;--line:#111;--cell:#fff;--blk:#111;--word:#a7d8ff;--sel:#ffda00;--bar:#dcefff;--muted:#6b6b6b;--key:#fff;--keyink:#111;--bad:#d0021b;--rev:#e63e3e;--pen:#8a8a8a;--shade:#dcdcdc;--accent:#4f85e5;--good:#1a62c9;
    position:fixed;inset:0;z-index:2147483000;display:flex;flex-direction:column;background:var(--bg);color:var(--ink);
    font:16px/1.35 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;
    padding:env(safe-area-inset-top) env(safe-area-inset-right) env(safe-area-inset-bottom) env(safe-area-inset-left);
    -webkit-user-select:none;user-select:none;-webkit-tap-highlight-color:transparent;height:100dvh}
  @media (prefers-color-scheme:dark){.ec{--bg:#121212;--ink:#f2f2f2;--line:#000;--cell:#3d3d40;--blk:#000;--word:#2a4a68;--good:#9fd2ff;--sel:#c9a200;--bar:#1f3346;--muted:#a0a0a0;--key:#335577;--keyink:#f2f2f2;--pen:#9a9a9a;--shade:#3a3a3a}}
  .ec *{box-sizing:border-box;min-width:0}
  .ec[hidden],.ec [hidden]{display:none!important}
  @media (max-width:600px){.ec-top .t{visibility:hidden}.ec-top button{padding:0 8px}}
  .ec button{font:inherit;color:inherit;background:none;border:0;cursor:pointer;touch-action:manipulation}
  .ec button:focus-visible{outline:3px solid var(--accent);outline-offset:-3px}
  .ec-top{display:flex;align-items:center;gap:4px;padding:4px 8px;min-height:48px;border-bottom:1px solid color-mix(in srgb,var(--ink) 15%,transparent)}
  .ec-top .t{flex:1;font-weight:700;font-size:15px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;padding:0 6px}
  .ec-top button{min-height:44px;padding:0 10px;border-radius:8px;font-size:15px}
  .ec-top button:hover{background:color-mix(in srgb,var(--ink) 8%,transparent)}
  .ec-top button.on{background:var(--ink);color:var(--bg)}
  .ec-main{flex:1;display:flex;min-height:0}
  .ec-play{flex:1;display:flex;flex-direction:column;min-height:0}
  .ec-bar{display:flex;align-items:stretch;background:var(--bar);min-height:64px}
  .ec-bar button.nav{width:48px;font-size:28px;line-height:1;flex:none}
  .ec-bar .clue{flex:1;display:flex;align-items:center;gap:10px;padding:8px 4px;text-align:left;font-size:18px;line-height:1.3}
  .ec-bar .clue b{flex:none;font-size:16px}
  .ec-bar .clue span{display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
  .ec-area{flex:1;position:relative;overflow:hidden;touch-action:none;min-height:120px}
  .ec-board{position:absolute;left:0;top:0;display:grid;background:var(--line);gap:1px;border:2px solid var(--line);transform-origin:0 0;will-change:transform}
  .ec-board.anim{transition:transform .14s ease-out}
  @media (prefers-reduced-motion:reduce){.ec-board.anim{transition:none}}
  .ec-c{position:relative;background:var(--cell);overflow:hidden}
  .ec-c.k{background:var(--blk)}
  .ec-c.sh{background:var(--shade)}
  .ec-c.w{background:var(--word)}
  .ec-c.s{background:var(--sel)}
  .ec-c .n{position:absolute;left:2px;top:0;line-height:1.1;font-size:var(--ns);font-weight:500;pointer-events:none}
  .ec-c .v{position:absolute;left:0;right:0;bottom:4%;text-align:center;font-weight:500;pointer-events:none;white-space:nowrap}
  .ec-c.p .v{color:var(--pen);font-style:italic}
  .ec-c.b .v{color:var(--bad)}
  .ec-c.b::after{content:"";position:absolute;inset:0;background:linear-gradient(to top right,transparent calc(50% - 1px),var(--bad) calc(50% - 1px),var(--bad) calc(50% + 1px),transparent calc(50% + 1px));opacity:.8}
  .ec-c.g .v{color:var(--good)}
  .ec-c.s .v{color:#111}
  .ec-c.rv::before{content:"";position:absolute;right:0;top:0;border-style:solid;border-width:0 9px 9px 0;border-color:transparent var(--rev) transparent transparent}
  .ec-c.ci::after{content:"";position:absolute;inset:2%;border:1px solid var(--ink);border-radius:50%;opacity:.55}
  .ec-c.o{box-shadow:inset 0 0 0 3px var(--oc)}
  .ec-c.rb .v{color:var(--accent)}
  .ec-board.tiny .n{display:none}
  .ec-mini{position:absolute;left:50%;top:50%;transform:translate(-50%,-50%);z-index:3;border:2px solid var(--ink);border-radius:6px;touch-action:none;box-shadow:0 1px 6px rgba(0,0,0,.3)}
  .ec-zoom{position:absolute;right:8px;bottom:8px;display:flex;flex-direction:column;gap:6px;z-index:2}
  .ec-zoom button{width:44px;height:44px;border-radius:50%;background:color-mix(in srgb,var(--bg) 35%,transparent);border:1.5px solid color-mix(in srgb,var(--ink) 30%,transparent);color:color-mix(in srgb,var(--ink) 60%,transparent);font-size:22px;font-weight:600;transition:background .15s,color .15s}
  .ec-zoom button[data-a=map]{font-size:20px}
  .ec-zoom button.on{background:var(--ink);color:var(--bg)}
  .ec-zoom button:active,.ec-zoom button:focus-visible{background:var(--bg);color:var(--ink)}
  @media (hover:hover){.ec-zoom button:hover{background:var(--bg);color:var(--ink)}}
  .ec-msg{position:absolute;inset:0;display:grid;place-items:center;color:var(--muted);text-align:center;padding:24px}
  .ec-kb{padding:6px 3px calc(6px + env(safe-area-inset-bottom));background:var(--bar);border-top:1px solid color-mix(in srgb,var(--ink) 15%,transparent);display:flex;flex-direction:column;gap:7px}
  .ec-kb .row{display:flex;gap:5px;justify-content:center}
  .ec-kb button{flex:1;max-width:46px;height:48px;border-radius:6px;background:var(--key);color:var(--keyink);font-size:20px;font-weight:500;box-shadow:0 1px 0 rgba(0,0,0,.3)}
  .ec-kb button.wide{max-width:76px;flex:1.5;font-size:clamp(11px,3.4vw,15px);padding:0 2px;white-space:nowrap;overflow:hidden}
  .ec-kb button.on{background:var(--ink);color:var(--bg)}
  .ec-kb button:active{filter:brightness(.85)}
  .ec-side{width:min(36%,420px);display:none;border-left:1px solid color-mix(in srgb,var(--ink) 15%,transparent)}
  .ec.wide .ec-side{display:grid;grid-template-columns:1fr 1fr}
  .ec-side section{display:flex;flex-direction:column;min-height:0}
  .ec-side h3{margin:0;padding:10px 12px 6px;font-size:13px;font-weight:700;border-bottom:1px solid color-mix(in srgb,var(--ink) 15%,transparent)}
  .ec-side ol{list-style:none;margin:0;padding:4px 0;overflow-y:auto;flex:1}
  .ec-side li{display:flex;gap:8px;padding:6px 12px;cursor:pointer;font-size:15px;border-left:6px solid transparent}
  .ec-side li b{flex:none;width:2em;text-align:right}
  .ec-side li.d{color:var(--muted)}
  .ec-side li.x{border-left-color:var(--word)}
  .ec-side li.cur{background:var(--word)}
  .ec-menu{position:absolute;z-index:5;background:var(--bg);color:var(--ink);border-radius:10px;box-shadow:0 6px 24px rgba(0,0,0,.3);padding:6px;display:flex;flex-direction:column;min-width:180px}
  .ec-menu button{text-align:left;min-height:44px;padding:0 14px;border-radius:6px}
  .ec-menu button:hover{background:color-mix(in srgb,var(--ink) 8%,transparent)}
  .ec-menu .sep{height:1px;background:color-mix(in srgb,var(--ink) 15%,transparent);margin:4px 0}
  .ec-toast{position:absolute;left:50%;top:120px;transform:translateX(-50%);background:var(--ink);color:var(--bg);padding:10px 16px;border-radius:10px;z-index:6;font-weight:600;max-width:90%;text-align:center}
  .ec-fab{position:fixed;right:14px;bottom:calc(14px + env(safe-area-inset-bottom));z-index:2147482999;background:#111;color:#fff;border:0;border-radius:999px;padding:0 18px;min-height:48px;font:600 15px -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;box-shadow:0 3px 12px rgba(0,0,0,.35);cursor:pointer}
  .ec-pick{position:fixed;inset:0;z-index:2147483100;background:rgba(0,0,0,.45);display:grid;place-items:center;padding:16px;font:16px/1.4 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif}
  .ec-pick *{box-sizing:border-box;min-width:0}
  .ec-pick .box{background:#fff;color:#111;border-radius:14px;width:min(520px,100%);max-height:90dvh;display:flex;flex-direction:column;overflow:hidden}
  @media (prefers-color-scheme:dark){.ec-pick .box{background:#1c1c1e;color:#f2f2f2}.ec-pick .day{border-color:#333}.ec-pick a{background:#2c2c2e}}
  .ec-pick header{display:flex;align-items:center;padding:14px 16px;gap:8px}
  .ec-pick header h2{flex:1;margin:0;font-size:20px}
  .ec-pick header button{min-height:44px;min-width:44px;border:0;background:none;font-size:22px;color:inherit;cursor:pointer}
  .ec-pick .list{overflow-y:auto;padding:0 16px 16px}
  .ec-pick .day{border-top:1px solid #e3e3e3;padding:10px 0}
  .ec-pick .day h4{margin:0 0 6px;font-size:14px;font-weight:700}
  .ec-pick .day .links{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:8px}
  .ec-pick a{display:flex;flex-direction:column;justify-content:center;min-height:56px;padding:8px 12px;border-radius:10px;background:#f1f3f5;color:inherit;text-decoration:none}
  .ec-pick a b{font-size:15px}
  .ec-pick a small{font-size:13px;opacity:.75;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
  .ec-pick a.nyt{border-left:5px solid #111}
  .ec-pick a.lat{border-left:5px solid #4f85e5}
  .ec-pick .none{opacity:.5;padding:8px 12px;font-size:14px;align-self:center}
  .ec-pick .note{padding:16px;opacity:.75}
  `;

  let root, els = {}, cellEls = [], builtFor = null;

  function mount() {
    if (root || !document.body) return;
    const st = document.createElement('style');
    st.textContent = CSS;
    document.head.appendChild(st);

    root = document.createElement('div');
    root.className = 'ec';
    root.hidden = true;
    root.innerHTML = `
      <div class="ec-top">
        <button data-a="close" title="Back to the classic view">‹ Classic</button>
        <div class="t" data-r="title">Loading…</div>
        <button data-a="pencil" title="Pencil (P)">Pencil</button>
        <button data-a="menu-check">Check</button>
        <button data-a="menu-reveal">Reveal</button>
        <button data-a="menu-more" title="More">⋯</button>
      </div>
      <div class="ec-main">
        <div class="ec-play">
          <div class="ec-bar">
            <button class="nav" data-a="prev" aria-label="Previous clue">‹</button>
            <button class="clue" data-a="flip" title="Tap to switch across or down"><b data-r="num"></b><span data-r="clue"></span></button>
            <button class="nav" data-a="next" aria-label="Next clue">›</button>
          </div>
          <div class="ec-area" data-r="area">
            <div class="ec-board" data-r="board"></div>
            <canvas class="ec-mini" data-r="mini" hidden aria-label="Map of the whole grid"></canvas>
            <div class="ec-zoom">
              <button data-a="map" aria-label="Map of the whole grid" title="Map" hidden>▦</button>
              <button data-a="zin" aria-label="Zoom in">+</button>
              <button data-a="zout" aria-label="Zoom out">−</button>
            </div>
            <div class="ec-msg" data-r="msg">Loading the puzzle…</div>
          </div>
          <div class="ec-kb" data-r="kb"></div>
        </div>
        <div class="ec-side" data-r="side">
          <section><h3>Across</h3><ol data-r="la"></ol></section>
          <section><h3>Down</h3><ol data-r="ld"></ol></section>
        </div>
      </div>`;
    document.body.appendChild(root);
    root.querySelectorAll('[data-r]').forEach((e) => { els[e.dataset.r] = e; });

    // on-screen keyboard
    const rows = ['QWERTYUIOP', 'ASDFGHJKL', 'ZXCVBNM'];
    els.kb.innerHTML = rows.map((row, i) => `<div class="row">${i === 2 ? '<button class="wide" data-k="rebus">Rebus</button>' : ''}${[...row].map((ch) => `<button data-k="${ch}">${ch}</button>`).join('')}${i === 2 ? '<button class="wide" data-k="back" aria-label="Delete">⌫</button>' : ''}</div>`).join('');
    els.kb.addEventListener('pointerdown', (e) => {
      const b = e.target.closest('button[data-k]');
      if (!b) return;
      e.preventDefault();
      const k = b.dataset.k;
      if (k === 'back') backspace();
      else if (k === 'rebus') toggleRebus();
      else typeLetter(k);
    });

    root.addEventListener('click', onClick);
    els.la.parentElement.parentElement.addEventListener('click', onListClick);
    setupGestures();
    setupMini();
    new ResizeObserver(() => { layout(true); }).observe(els.area);
    window.addEventListener('keydown', onKey, true);

    fab = document.createElement('button');
    fab.className = 'ec-fab';
    fab.addEventListener('click', () => { if (gidFromPath()) openScreen(); else openPicker(); });
    document.body.appendChild(fab);

    tickRoute();
    setInterval(tickRoute, 600);
  }

  let fab;
  function tickRoute() {
    const gid = gidFromPath();
    if (gid !== ui.gid) {
      ui.gid = gid;
      dropOwn();
      if (!gid) closeScreen(true);
      else if (store.get('auto', true)) openScreen();
    }
    fab.textContent = gid ? 'Easy mode' : 'Today’s NYT & LA Times';
    fab.hidden = !!(gid && ui.open);
  }

  function openScreen() {
    ui.open = true;
    root.hidden = false;
    document.documentElement.style.overflow = 'hidden';
    paintPage(true);
    if (document.activeElement && document.activeElement.blur) document.activeElement.blur();
    store.set('auto', true);
    fab.hidden = true;
    render();
    const gid = ui.gid;
    const stillWaiting = () => !game && ui.open && ui.gid === gid;
    setTimeout(() => { if (stillWaiting()) { if (net.ws && net.ws.readyState === 1) requestSync(); else connectOwn(); } }, 3000);
    setTimeout(() => { if (stillWaiting()) connectOwn(); }, 7000);
    setTimeout(() => { if (stillWaiting()) els.msg.textContent = 'Still loading. If this doesn’t clear up, reload the page.'; }, 15000);
    layout(true);
  }

  function closeScreen(silent) {
    ui.open = false;
    if (root) root.hidden = true;
    document.documentElement.style.overflow = '';
    paintPage(false);
    if (!silent) store.set('auto', false);
    if (fab) fab.hidden = false;
  }

  // Match the page (and the browser's bars, which take their color from it) to this
  // screen, so no white strip shows around Safari's toolbar or the status bar.
  let themeMeta = null, oldTheme = null;
  function paintPage(on) {
    const de = document.documentElement, body = document.body;
    if (!on) {
      de.style.background = ''; if (body) body.style.background = '';
      if (themeMeta) { if (oldTheme == null) themeMeta.remove(); else themeMeta.content = oldTheme; themeMeta = null; }
      return;
    }
    const bg = getComputedStyle(root).getPropertyValue('--bg').trim() || '#fff';
    de.style.background = bg; if (body) body.style.background = bg;
    if (!themeMeta) {
      themeMeta = document.querySelector('meta[name="theme-color"]');
      oldTheme = themeMeta ? themeMeta.content : null;
      if (!themeMeta) { themeMeta = document.createElement('meta'); themeMeta.name = 'theme-color'; document.head.appendChild(themeMeta); }
    }
    themeMeta.content = bg;
  }

  function onGameLoaded() {
    ui.wasSolved = game.solved;
    const saved = store.get('pos:' + (gidFromPath() || net.gid), null);
    if (saved && isOpen(saved[0], saved[1])) { ui.r = saved[0]; ui.c = saved[1]; ui.dir = saved[2] === 'down' ? 'down' : 'across'; }
    else {
      const first = game.words[0];
      [ui.r, ui.c] = first ? first.cells[0] : [0, 0];
      ui.dir = first ? first.dir : 'across';
    }
    if (!game.at[ui.r][ui.c][ui.dir]) ui.dir = ui.dir === 'across' ? 'down' : 'across';
    ui.zoom = null; // picked in layout(): giant grids start zoomed in
    queueRender();
  }

  function buildBoard() {
    const { rows, cols } = game;
    els.board.style.gridTemplateColumns = `repeat(${cols}, var(--cs))`;
    els.board.style.gridTemplateRows = `repeat(${rows}, var(--cs))`;
    let html = '';
    for (let r = 0; r < rows; r++) {
      for (let c = 0; c < cols; c++) {
        const cell = game.grid[r][c];
        html += `<div class="ec-c" data-rc="${r},${c}">${cell.number ? `<span class="n">${esc(cell.number)}</span>` : ''}<span class="v"></span></div>`;
      }
    }
    els.board.innerHTML = html;
    cellEls = [...els.board.children];
    builtFor = game;
    buildLists();
    layout(true);
  }

  function buildLists() {
    const li = (w) => `<li data-w="${w.i}"><b>${esc(w.num)}</b><span>${esc(w.clue)}</span></li>`;
    els.la.innerHTML = game.lists.across.map(li).join('');
    els.ld.innerHTML = game.lists.down.map(li).join('');
  }

  let renderQueued = false;
  function queueRender() {
    if (renderQueued) return;
    renderQueued = true;
    requestAnimationFrame(() => { renderQueued = false; render(); });
  }

  function render() {
    if (!root || !ui.open) return;
    if (!game) { els.msg.hidden = false; els.title.textContent = 'Loading…'; return; }
    els.msg.hidden = true;
    if (builtFor !== game) buildBoard();
    const w = curWord();
    const inWord = new Set(w.cells.map(([r, c]) => r * game.cols + c));
    const others = {};
    const now = Date.now();
    for (const [id, cur] of Object.entries(game.cursors)) {
      if (id === myId() || now - cur.t > 15 * 60 * 1000) continue;
      const u = game.users[id];
      if (u && u.color) others[cur.r * game.cols + cur.c] = u.color;
    }
    for (let r = 0; r < game.rows; r++) {
      for (let c = 0; c < game.cols; c++) {
        const i = r * game.cols + c;
        const cell = game.grid[r][c];
        const el = cellEls[i];
        const isSel = r === ui.r && c === ui.c;
        let cls = 'ec-c';
        if (cell.black) cls += ' k';
        else {
          if (isSel) cls += ' s';
          else if (inWord.has(i)) cls += ' w';
          else if (game.shades.has(i)) cls += ' sh';
          if (cell.pencil) cls += ' p';
          if (cell.bad) cls += ' b';
          if (cell.good && !cell.revealed) cls += ' g';
          if (cell.revealed) cls += ' rv';
          if (game.circles.has(i)) cls += ' ci';
          if (others[i]) { cls += ' o'; el.style.setProperty('--oc', others[i]); }
          if (isSel && ui.rebus !== null) cls += ' rb';
        }
        if (el.className !== cls) el.className = cls;
        if (!cell.black) {
          const v = isSel && ui.rebus !== null ? ui.rebus + '|' : cell.value;
          const vEl = el.lastChild;
          if (vEl.textContent !== v) {
            vEl.textContent = v;
            vEl.style.fontSize = v.length > 1 ? `calc(var(--cs) * ${(0.62 / Math.pow(v.length, 0.75)).toFixed(3)})` : '';
          }
        }
      }
    }
    // clue bar
    els.num.textContent = (w.num != null ? w.num : '') + (w.dir === 'across' ? 'A' : 'D');
    els.clue.textContent = w.clue;
    els.title.textContent = game.info.title || 'Crossword';
    root.querySelector('[data-a="pencil"]').classList.toggle('on', ui.pencil);
    const rb = els.kb.querySelector('[data-k="rebus"]');
    if (rb) rb.classList.toggle('on', ui.rebus !== null);
    // keyboard
    const coarse = matchMedia('(pointer: coarse)').matches;
    els.kb.hidden = !(ui.keys == null ? coarse : ui.keys);
    // lists
    if (root.classList.contains('wide')) {
      const cross = game.at[ui.r][ui.c][w.dir === 'across' ? 'down' : 'across'];
      for (const li of root.querySelectorAll('.ec-side li')) {
        const lw = game.words[+li.dataset.w];
        li.className = (lw === w ? 'cur' : lw === cross ? 'x' : '') + (wordFull(lw) ? ' d' : '');
      }
      const curLi = root.querySelector('.ec-side li.cur');
      const crossLi = root.querySelector('.ec-side li.x');
      [curLi, crossLi].forEach((li) => { if (li) scrollIntoList(li); });
    }
    layout(false);
    // solved?
    const solved = isSolved();
    if (solved && !ui.wasSolved) toast('Solved. Nicely done!', 4000);
    ui.wasSolved = solved;
  }

  function scrollIntoList(li) {
    const ol = li.parentElement;
    const top = li.offsetTop - ol.offsetTop;
    if (top < ol.scrollTop || top + li.offsetHeight > ol.scrollTop + ol.clientHeight) ol.scrollTop = top - ol.clientHeight / 3;
  }

  // size the board to fit, then keep the current word in view when zoomed
  let size = 20;
  function layout(resized) {
    if (!root || !ui.open) return;
    root.classList.toggle('wide', root.clientWidth >= 900 && root.clientHeight >= 500);
    if (!game || builtFor !== game) return;
    const W = els.area.clientWidth, H = els.area.clientHeight;
    const base = fitSize(W, H);
    if (ui.zoom == null) ui.zoom = base < MIN_FIT ? Math.min(maxZoom(base), READABLE / base) : 1;
    size = Math.floor(base * ui.zoom);
    els.board.classList.toggle('tiny', size < 13);
    els.board.style.setProperty('--cs', size + 'px');
    els.board.style.setProperty('--ns', Math.max(7, Math.round(size * 0.3)) + 'px');
    els.board.style.fontSize = Math.round(size * 0.62) + 'px';
    const bw = game.cols * (size + 1) + 3, bh = game.rows * (size + 1) + 3;
    if (ui.follow) {
      if (bw <= W) ui.panX = -(W - bw) / 2;
      else {
        const w = curWord();
        const c0 = w.cells[0][1], c1 = w.cells[w.cells.length - 1][1];
        const x0 = c0 * (size + 1), x1 = (c1 + 1) * (size + 1), cx = ui.c * (size + 1);
        const m = size;
        if (x1 - x0 + 2 * m <= W) { if (x0 - m < ui.panX) ui.panX = x0 - m; if (x1 + m > ui.panX + W) ui.panX = x1 + m - W; }
        else ui.panX = cx - W / 2;
        ui.panX = clamp(ui.panX, 0, bw - W);
      }
      if (bh <= H) ui.panY = -(H - bh) / 2;
      else {
        const w = curWord();
        const [r0] = w.cells[0], [r1] = w.cells[w.cells.length - 1];
        const y0 = r0 * (size + 1), y1 = (r1 + 1) * (size + 1), cy = ui.r * (size + 1);
        const m = size;
        if (y1 - y0 + 2 * m <= H) { if (y0 - m < ui.panY) ui.panY = y0 - m; if (y1 + m > ui.panY + H) ui.panY = y1 + m - H; }
        else ui.panY = cy - H / 2;
        ui.panY = clamp(ui.panY, 0, bh - H);
      }
    } else {
      ui.panX = bw <= W ? -(W - bw) / 2 : clamp(ui.panX, 0, bw - W);
      ui.panY = bh <= H ? -(H - bh) / 2 : clamp(ui.panY, 0, bh - H);
    }
    els.board.classList.toggle('anim', !resized && !dragging);
    els.board.style.transform = `translate(${-ui.panX}px, ${-ui.panY}px)`;
    view = { W, H, bw, bh };
    drawMini();
  }

  // When the whole grid would need squares smaller than MIN_FIT, it opens zoomed in to READABLE.
  const MIN_FIT = 16, READABLE = 26;
  const maxZoom = (base) => Math.max(4, 64 / base);
  let view = { W: 0, H: 0, bw: 0, bh: 0 };
  const isBig = () => view.bw > view.W + 1 || view.bh > view.H + 1;

  // A small map of the whole grid, shown when it doesn't fit; tap or drag it to move around.
  function drawMini() {
    const mini = els.mini;
    const mapBtn = root.querySelector('[data-a="map"]');
    mapBtn.hidden = !game || !isBig();
    mapBtn.classList.toggle('on', ui.mapOpen);
    if (!game || !isBig() || !ui.mapOpen) { mini.hidden = true; return; }
    mini.hidden = false;
    let mw = Math.round(Math.min(320, view.W * 0.8));
    let mh = Math.round(mw * game.rows / game.cols);
    if (mh > view.H * 0.85) { mh = Math.round(view.H * 0.85); mw = Math.round(mh * game.cols / game.rows); }
    const dpr = window.devicePixelRatio || 1;
    if (mini.width !== mw * dpr || mini.height !== mh * dpr) {
      mini.width = mw * dpr; mini.height = mh * dpr;
      mini.style.width = mw + 'px'; mini.style.height = mh + 'px';
    }
    const cs = getComputedStyle(root);
    const C = {};
    for (const v of ['--cell', '--blk', '--sel', '--word', '--pen', '--accent']) C[v] = cs.getPropertyValue(v).trim();
    const col = (v) => C[v];
    const ctx = mini.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const cw = mw / game.cols, ch = mh / game.rows;
    ctx.fillStyle = col('--cell'); ctx.fillRect(0, 0, mw, mh);
    const w = curWord();
    const inWord = new Set(w.cells.map(([r, c]) => r * game.cols + c));
    for (let r = 0; r < game.rows; r++) {
      for (let c = 0; c < game.cols; c++) {
        const cell = game.grid[r][c];
        let fill = null;
        if (cell.black) fill = col('--blk');
        else if (r === ui.r && c === ui.c) fill = col('--sel');
        else if (inWord.has(r * game.cols + c)) fill = col('--word');
        else if (cell.value) fill = col('--pen');
        if (fill) {
          ctx.globalAlpha = fill === col('--pen') ? 0.35 : 1;
          ctx.fillStyle = fill; ctx.fillRect(c * cw, r * ch, Math.ceil(cw), Math.ceil(ch));
        }
      }
    }
    ctx.globalAlpha = 1;
    const sx = mw / view.bw, sy = mh / view.bh;
    ctx.strokeStyle = col('--accent'); ctx.lineWidth = 2;
    ctx.strokeRect(Math.max(1, ui.panX * sx), Math.max(1, ui.panY * sy), Math.min(mw - 2, view.W * sx), Math.min(mh - 2, view.H * sy));
  }

  function setupMini() {
    const mini = els.mini;
    const go = (e) => {
      const rect = mini.getBoundingClientRect();
      const fx = clamp((e.clientX - rect.left) / rect.width, 0, 1), fy = clamp((e.clientY - rect.top) / rect.height, 0, 1);
      ui.follow = false;
      ui.panX = fx * view.bw - view.W / 2;
      ui.panY = fy * view.bh - view.H / 2;
      dragging = true;
      layout(true);
      dragging = false;
    };
    mini.addEventListener('pointerdown', (e) => { e.stopPropagation(); mini.setPointerCapture(e.pointerId); go(e); });
    mini.addEventListener('pointermove', (e) => { if (mini.hasPointerCapture(e.pointerId)) go(e); });
    // let go to land there: the map closes so it never covers the puzzle
    mini.addEventListener('pointerup', () => { ui.mapOpen = false; drawMini(); });
  }

  function setZoom(z, cx, cy) {
    const old = size;
    const W = els.area.clientWidth, H = els.area.clientHeight;
    if (cx == null) { cx = W / 2; cy = H / 2; }
    const bx = ui.panX + cx, by = ui.panY + cy; // board point under the focus
    const base = fitSize(W, H);
    ui.zoom = clamp(z, 1, maxZoom(base));
    ui.follow = false;
    const next = Math.floor(base * ui.zoom);
    ui.panX = bx * ((next + 1) / (old + 1)) - cx;
    ui.panY = by * ((next + 1) / (old + 1)) - cy;
    layout(true);
  }

  // largest square size where the whole grid (1px lines, 2px border) fits with a small margin
  function fitSize(W, H) {
    return Math.max(3, Math.min(Math.floor((W - 11) / game.cols), Math.floor((H - 11) / game.rows)) - 1);
  }

  // taps select squares; one finger drags when zoomed; two fingers pinch
  let dragging = false;
  function setupGestures() {
    const pts = new Map();
    let start = null, pinch = null;
    const area = els.area;
    area.addEventListener('pointerdown', (e) => {
      if (e.target.closest('.ec-zoom,.ec-mini')) return;
      area.setPointerCapture(e.pointerId);
      pts.set(e.pointerId, { x: e.clientX, y: e.clientY });
      if (pts.size === 1) start = { x: e.clientX, y: e.clientY, px: ui.panX, py: ui.panY, moved: false };
      if (pts.size === 2 && game) {
        const [a, b] = [...pts.values()];
        const rect = area.getBoundingClientRect();
        pinch = { d: Math.hypot(a.x - b.x, a.y - b.y), z: ui.zoom, cx: (a.x + b.x) / 2 - rect.left, cy: (a.y + b.y) / 2 - rect.top };
        if (start) start.moved = true;
      }
    });
    area.addEventListener('pointermove', (e) => {
      if (!pts.has(e.pointerId) || !game) return;
      pts.set(e.pointerId, { x: e.clientX, y: e.clientY });
      if (pinch && pts.size >= 2) {
        const [a, b] = [...pts.values()];
        const d = Math.hypot(a.x - b.x, a.y - b.y);
        setZoom(pinch.z * d / pinch.d, pinch.cx, pinch.cy);
        return;
      }
      if (start && pts.size === 1) {
        const dx = e.clientX - start.x, dy = e.clientY - start.y;
        if (!start.moved && Math.hypot(dx, dy) > 8) start.moved = true;
        if (start.moved && isBig()) {
          dragging = true;
          ui.follow = false;
          ui.panX = start.px - dx;
          ui.panY = start.py - dy;
          layout(true);
        }
      }
    });
    const end = (e) => {
      if (!pts.has(e.pointerId)) return;
      pts.delete(e.pointerId);
      if (pts.size < 2) pinch = null;
      if (pts.size === 0) {
        if (start && !start.moved && game) tapAt(e.clientX, e.clientY);
        start = null;
        dragging = false;
      }
    };
    area.addEventListener('pointerup', end);
    area.addEventListener('pointercancel', end);
    area.addEventListener('wheel', (e) => {
      if (!game) return;
      e.preventDefault();
      const rect = area.getBoundingClientRect();
      if (e.ctrlKey || e.metaKey) setZoom(ui.zoom * Math.exp(-e.deltaY / 200), e.clientX - rect.left, e.clientY - rect.top);
      else if (isBig()) { ui.follow = false; ui.panX += e.deltaX; ui.panY += e.deltaY; layout(true); }
    }, { passive: false });
  }

  function tapAt(x, y) {
    const rect = els.board.getBoundingClientRect();
    const c = Math.floor((x - rect.left - 2) / (size + 1)), r = Math.floor((y - rect.top - 2) / (size + 1));
    if (!isOpen(r, c)) return;
    if (r === ui.r && c === ui.c) { toggleDir(); return; }
    select(r, c);
  }

  // ---------- 5. buttons, menus, keys ----------
  function onClick(e) {
    const b = e.target.closest('[data-a]');
    if (!b || !root.contains(b)) { closeMenu(); return; }
    const a = b.dataset.a;
    if (!a.startsWith('menu-') && !b.closest('.ec-menu')) closeMenu();
    if (!game && !['close', 'menu-more', 'puzzles'].includes(a)) return;
    switch (a) {
      case 'close': closeScreen(); break;
      case 'pencil': ui.pencil = !ui.pencil; queueRender(); break;
      case 'prev': jumpWord(-1); break;
      case 'next': jumpWord(1); break;
      case 'flip': toggleDir(); break;
      case 'map': ui.mapOpen = !ui.mapOpen; drawMini(); break;
      case 'zin': setZoom(ui.zoom * 1.5); ui.follow = true; layout(false); break;
      case 'zout': setZoom(ui.zoom / 1.5); ui.follow = true; layout(false); break;
      case 'menu-check': showMenu(b, [['Check square', 'c-square'], ['Check word', 'c-word'], ['Check puzzle', 'c-puzzle']]); break;
      case 'menu-reveal': showMenu(b, [['Reveal square', 'r-square'], ['Reveal word', 'r-word'], ['Reveal puzzle', 'r-puzzle']]); break;
      case 'menu-more': {
        const kbOn = !els.kb.hidden;
        showMenu(b, [['Today’s NYT & LA Times', 'puzzles'], [kbOn ? 'Hide on-screen keyboard' : 'Show on-screen keyboard', 'keys'], ['Rebus (several letters)', 'rebus'], ['sep'], ['Back to the classic view', 'close']]);
        break;
      }
      case 'c-square': case 'c-word': case 'c-puzzle':
        emit('check', { scope: scope(a.slice(2)) }); closeMenu(); break;
      case 'r-square': case 'r-word':
        emit('reveal', { scope: scope(a.slice(2)) }); closeMenu(); break;
      case 'r-puzzle':
        if (b.dataset.sure) { emit('reveal', { scope: scope('puzzle') }); closeMenu(); }
        else { b.dataset.sure = '1'; b.textContent = 'Tap again to reveal everything'; }
        break;
      case 'puzzles': closeMenu(); openPicker(); break;
      case 'keys': ui.keys = els.kb.hidden; store.set('keys', ui.keys); closeMenu(); queueRender(); setTimeout(() => layout(true), 50); break;
      case 'rebus': closeMenu(); toggleRebus(); break;
      default: break;
    }
  }

  function onListClick(e) {
    const li = e.target.closest('li[data-w]');
    if (li && game) goWord(game.words[+li.dataset.w]);
  }

  let menuEl = null;
  function showMenu(anchor, items) {
    const again = menuEl && menuEl.dataset.for === anchor.dataset.a;
    closeMenu();
    if (again) return;
    menuEl = document.createElement('div');
    menuEl.className = 'ec-menu';
    menuEl.dataset.for = anchor.dataset.a;
    menuEl.innerHTML = items.map(([label, act]) => (label === 'sep' ? '<div class="sep"></div>' : `<button data-a="${act}">${esc(label)}</button>`)).join('');
    root.appendChild(menuEl);
    const r = anchor.getBoundingClientRect(), rr = root.getBoundingClientRect();
    const left = clamp(r.right - rr.left - menuEl.offsetWidth, 6, rr.width - menuEl.offsetWidth - 6);
    menuEl.style.left = left + 'px';
    menuEl.style.top = (r.bottom - rr.top + 4) + 'px';
  }
  function closeMenu() { if (menuEl) { menuEl.remove(); menuEl = null; } }

  let toastTimer = 0;
  function toast(text, ms) {
    if (!root || !ui.open) return;
    let t = root.querySelector('.ec-toast');
    if (!t) { t = document.createElement('div'); t.className = 'ec-toast'; root.appendChild(t); }
    t.textContent = text;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => t.remove(), ms || 2200);
  }

  function onKey(e) {
    if (!ui.open || !root || root.hidden) return;
    if (document.querySelector('.ec-pick')) { if (e.key === 'Escape') closePicker(); return; }
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    if (!game) return;
    const k = e.key;
    let handled = true;
    if (/^[a-zA-Z0-9]$/.test(k)) typeLetter(k.toUpperCase());
    else if (k === 'Backspace') backspace();
    else if (k === 'Delete') { if (!locked(ui.r, ui.c)) setCell(ui.r, ui.c, ''); }
    else if (k === 'ArrowLeft') arrow(0, -1);
    else if (k === 'ArrowRight') arrow(0, 1);
    else if (k === 'ArrowUp') arrow(-1, 0);
    else if (k === 'ArrowDown') arrow(1, 0);
    else if (k === ' ') toggleDir();
    else if (k === 'Tab') jumpWord(e.shiftKey ? -1 : 1);
    else if (k === 'Enter') { if (ui.rebus !== null) toggleRebus(); else jumpWord(e.shiftKey ? -1 : 1); }
    else if (k === 'Escape') { if (ui.rebus !== null) toggleRebus(); else if (menuEl) closeMenu(); else handled = false; }
    else if (k === '.' || k === 'Insert') toggleRebus();
    else handled = false;
    if (handled) { e.preventDefault(); e.stopImmediatePropagation(); }
  }

  // ---------- 6. today's NYT & LA Times picker ----------
  const MONTHS = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'];
  function parseTitle(title) {
    const t = String(title || '');
    let src = null;
    if (/^NY Times,/i.test(t)) src = 'nyt';
    else if (/^L\.?\s?A\.? Times,/i.test(t)) src = 'lat';
    if (!src) return null;
    const m = /\b(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s+(\d{1,2}),\s*(\d{4})/i.exec(t);
    if (!m) return null;
    const d = new Date(+m[3], MONTHS.indexOf(m[1].slice(0, 3).toLowerCase()), +m[2]);
    const extra = (t.split(/\d{4}/)[1] || '').replace(/^[\s\-–:]+/, '').replace(/^"|"$/g, '').trim();
    return { src, date: d, key: d.getFullYear() + '-' + (d.getMonth() + 1) + '-' + d.getDate(), extra };
  }

  async function loadDailies() {
    const found = {};
    for (let page = 0; page < 3; page++) {
      const q = new URLSearchParams({
        page: String(page), pageSize: '100',
        'filter[nameOrTitleFilter]': 'Times',
        'filter[sizeFilter][Mini]': 'false',
        'filter[sizeFilter][Standard]': 'true',
      });
      const res = await fetch('/api/puzzle_list?' + q.toString());
      if (!res.ok) throw new Error('HTTP ' + res.status);
      const { puzzles = [] } = await res.json();
      for (const p of puzzles) {
        const info = (p.content && p.content.info) || {};
        const t = parseTitle(info.title);
        if (!t) continue;
        const day = (found[t.key] = found[t.key] || { date: t.date, nyt: null, lat: null });
        if (!day[t.src]) {
          const g = (p.content && p.content.grid) || [];
          day[t.src] = { pid: p.pid, size: g.length && g[0] ? g.length + '×' + g[0].length : '', author: info.author || '', extra: t.extra };
        }
      }
      if (Object.keys(found).length >= 8 || puzzles.length < 100) break;
    }
    return Object.values(found).sort((a, b) => b.date - a.date).slice(0, 8);
  }

  function openPicker() {
    closePicker();
    const wrap = document.createElement('div');
    wrap.className = 'ec-pick';
    wrap.innerHTML = `<div class="box" role="dialog" aria-label="Daily puzzles"><header><h2>Daily puzzles</h2><button aria-label="Close">✕</button></header><div class="list"><div class="note">Finding the latest NYT and LA Times puzzles…</div></div></div>`;
    document.body.appendChild(wrap);
    wrap.addEventListener('click', (e) => { if (e.target === wrap || e.target.closest('header button')) closePicker(); });
    const list = wrap.querySelector('.list');
    // Started from the bookmark (no add-on installed): a normal link would reload the
    // page and drop Easy Cross, so switch puzzles inside the site instead.
    list.addEventListener('click', (e) => {
      const a = e.target.closest('a[href]');
      if (!a || !window.__easyCrossBookmarklet) return;
      e.preventDefault();
      closePicker();
      history.pushState({}, '', a.getAttribute('href'));
      dispatchEvent(new PopStateEvent('popstate', { state: {} }));
    });
    const today = new Date();
    const sameDay = (a, b) => a.getFullYear() === b.getFullYear() && a.getMonth() === b.getMonth() && a.getDate() === b.getDate();
    const link = (p, src) => {
      if (!p) return `<div class="none">${src === 'nyt' ? 'NYT' : 'LA Times'} not posted yet</div>`;
      const name = src === 'nyt' ? 'New York Times' : 'LA Times';
      const sub = [p.size, p.extra || p.author.split('/')[0].trim()].filter(Boolean).join(' · ');
      return `<a class="${src}" href="/beta/play/${encodeURIComponent(p.pid)}"><b>${esc(name)}</b><small>${esc(sub)}</small></a>`;
    };
    loadDailies().then((days) => {
      if (!days.length) { list.innerHTML = '<div class="note">No NYT or LA Times puzzles found right now.</div>'; return; }
      list.innerHTML = days.map((d) => {
        const label = sameDay(d.date, today) ? 'Today · ' : '';
        const name = d.date.toLocaleDateString(undefined, { weekday: 'long', month: 'short', day: 'numeric' });
        return `<div class="day"><h4>${esc(label + name)}</h4><div class="links">${link(d.nyt, 'nyt')}${link(d.lat, 'lat')}</div></div>`;
      }).join('');
    }).catch(() => { list.innerHTML = '<div class="note">Couldn’t load the puzzle list. Check the connection and try again.</div>'; });
  }
  function closePicker() { const p = document.querySelector('.ec-pick'); if (p) p.remove(); }

  // expose a tiny hook for testing in the console
  window.__easyCrossDebug = { get game() { return game; }, ui, net };
  // Tapping the bookmark again (or the first time, on the home page) opens the right screen.
  window.__easyCrossOpen = () => { if (!root) return; if (gidFromPath()) openScreen(); else openPicker(); };
  if (window.__easyCrossBookmarklet && !gidFromPath()) setTimeout(() => window.__easyCrossOpen(), 0);

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', mount);
  else mount();
})();
