"use strict";
// ABP live demo UI. The server (demo-web) streams one JSON event per line
// over Server-Sent Events; everything on this page is built from them.

const $ = (s, root = document) => root.querySelector(s);
const HEADER_LEN = 11; // ABP frame header, bytes
const SVGNS = "http://www.w3.org/2000/svg";

function el(tag, cls, text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text != null) e.textContent = text;
  return e;
}
function svg(tag, attrs = {}) {
  const e = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  return e;
}
function html(strings, ...vals) {
  const esc = (v) => String(v).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const isRaw = (v) => v !== null && typeof v === "object" && "__html" in v;
  return strings.reduce((out, s, i) => out + s + (i < vals.length ? (isRaw(vals[i]) ? vals[i].__html : esc(vals[i])) : ""), "");
}
const raw = (s) => ({ __html: s });

function bytesParts(n) {
  if (n < 1024) return [String(n), "B"];
  if (n < 1048576) return [(n / 1024).toFixed(1), "KiB"];
  return [(n / 1048576).toFixed(2), "MiB"];
}
const fmtBytes = (n) => bytesParts(n).join(" ");
function fmtMs(ms) {
  if (ms == null || isNaN(ms)) return "—";
  if (ms < 1) return ms.toFixed(2) + " ms";
  if (ms < 10) return ms.toFixed(1) + " ms";
  if (ms < 1000) return Math.round(ms) + " ms";
  return (ms / 1000).toFixed(2) + " s";
}
function msParts(ms) {
  const s = fmtMs(ms);
  const i = s.lastIndexOf(" ");
  return [s.slice(0, i), s.slice(i + 1)];
}
const field = (detail, key) => {
  const m = new RegExp(key + '=("?)([^" ]*)\\1').exec(detail || "");
  return m ? m[2] : null;
};

// ------------------------------------------------------------------ views
function show(view) {
  for (const id of ["setup", "live", "report"]) $("#" + id).hidden = id !== view;
  for (const b of document.querySelectorAll(".tabs button")) b.setAttribute("aria-selected", String(b.dataset.view === view));
}
for (const b of document.querySelectorAll(".tabs button")) {
  b.addEventListener("click", () => { if (!b.disabled) show(b.dataset.view); });
}
const tab = (view) => $(`.tabs button[data-view="${view}"]`);

// ------------------------------------------------------------------ setup
let cfg = null;
const opts = { file: 1048576, rounds: 6 };

function segmented(id, key, numeric, onChange) {
  const root = $("#" + id);
  for (const b of root.querySelectorAll("button")) {
    b.addEventListener("click", () => {
      for (const o of root.querySelectorAll("button")) o.setAttribute("aria-pressed", String(o === b));
      opts[key] = numeric ? Number(b.dataset.v) : b.dataset.v;
      if (onChange) onChange(opts[key]);
    });
  }
}
segmented("file", "file", true);
function setRounds(n) { opts.rounds = Math.min(12, Math.max(1, n)); $("#rounds").textContent = opts.rounds; }
$("#rounds-dec").addEventListener("click", () => setRounds(opts.rounds - 1));
$("#rounds-inc").addEventListener("click", () => setRounds(opts.rounds + 1));
$("#cancel-on").addEventListener("change", (e) => { $("#cancel-after").disabled = !e.target.checked; });

async function loadConfig() {
  try {
    cfg = await fetch("/api/config").then((r) => r.json());
  } catch (err) {
    setOllama(false, "demo-web is not reachable");
    return;
  }
  const models = cfg.models || [];
  for (const [id, def] of [["#model-a", cfg.default_a], ["#model-b", cfg.default_b]]) {
    const sel = $(id);
    const keep = sel.value;
    sel.innerHTML = "";
    for (const m of models) {
      const o = el("option", null, `${m.name}${m.params ? "  ·  " + m.params : ""}  ·  ${fmtBytes(m.size)}`);
      o.value = m.name;
      sel.appendChild(o);
    }
    sel.value = keep && models.some((m) => m.name === keep) ? keep : def;
  }
  if (!$("#persona-b").value) $("#persona-b").value = cfg.persona_b;
  if (!$("#task").value) $("#task").value = cfg.tasks[0];
  if (cfg.max_time_s) $("#max-time").textContent = cfg.max_time_s >= 60 ? `${cfg.max_time_s / 60} minutes` : `${cfg.max_time_s} s`;
  const chips = $("#task-chips");
  chips.innerHTML = "";
  for (const t of cfg.tasks) {
    const c = el("button", "chip", t);
    c.type = "button";
    c.addEventListener("click", () => { $("#task").value = t; });
    chips.appendChild(c);
  }
  if (cfg.error) setOllama(false, cfg.error);
  else if (models.length === 0) setOllama(false, "Ollama has no models: run `ollama pull llama3.2:1b` and `ollama pull qwen2.5:1.5b`");
  else setOllama(true, `${models.length} model${models.length > 1 ? "s" : ""} ready in Ollama at ${cfg.ollama}`);
}
function setOllama(ok, text) {
  $("#ollama-dot").className = "dot " + (ok ? "ok" : "bad");
  $("#ollama-status").textContent = text;
  $("#start").disabled = !ok;
  if (!ok) setTimeout(() => { if (!$("#setup").hidden) loadConfig(); }, 4000);
}

$("#start").addEventListener("click", async () => {
  const body = {
    model_a: $("#model-a").value,
    model_b: $("#model-b").value,
    persona_b: $("#persona-b").value.trim(),
    task: $("#task").value.trim(),
    max_rounds: opts.rounds,
    interrupt: $("#cancel-on").checked ? Number($("#cancel-after").value) || 0 : 0,
    file: opts.file,
    max_tokens: 80,
  };
  $("#start").disabled = true;
  $("#setup-error").hidden = true;
  try {
    const r = await fetch("/api/sessions", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    const j = await r.json();
    if (!r.ok) throw new Error(j.error || r.statusText);
    beginLive(j.id, body);
  } catch (err) {
    $("#setup-error").textContent = "Could not start the session: " + err.message;
    $("#setup-error").hidden = false;
  } finally {
    $("#start").disabled = false;
  }
});

// ------------------------------------------------------------------- live
let S = null; // the current session's state
let es = null;
let clockTimer = null;

function beginLive(id, body) {
  S = {
    id, opts: body,
    frames: [],      // every frame event, both sides' view
    sent: [],        // frames as their sender traced them: each frame once
    logs: [],
    turns: [],       // turn_end events
    bubbles: {},
    lastA: null,
    procs: {},
    connected: null,
    start: null, done: null, cancel: null, end: null,
    file: null,      // the file transfer agent A asked for
    decisions: [],
    attach: null,
    limit: null,
    chatStreams: {}, // stream -> turn
    streams: new Set(),
    counts: {},
    bytes: { ab: 0, ba: 0 },
    t0: performance.now(),
    lastT: 0,
    autoscroll: true,
    lastPkt: { ab: 0, ba: 0 },
    dirty: false,
  };
  $("#chat-inner").innerHTML = "";
  $("#feed").innerHTML = "";
  feedPinned = true;
  $("#logs").innerHTML = "";
  $("#mix").innerHTML = "";
  $("#peer-a").textContent = body.model_a;
  $("#peer-b").textContent = body.model_b + " · starting…";
  $("#pipe-label").innerHTML = "starting agent B…";
  setState("starting", "run");
  $("#stop").hidden = false;
  tab("live").disabled = false;
  tab("report").disabled = true;
  updateTiles();
  show("live");
  sys(raw(html`Session started: <b>${body.model_a}</b> (A) will talk with <b>${body.model_b}</b> (B)`));

  clearInterval(clockTimer);
  clockTimer = setInterval(() => { $("#clock").textContent = ((performance.now() - S.t0) / 1000).toFixed(1) + " s"; }, 100);

  if (es) es.close();
  es = new EventSource(`/api/sessions/${id}/events`);
  es.onmessage = (m) => handle(JSON.parse(m.data));
  es.addEventListener("eof", () => es.close());
}

function setState(text, cls) {
  const p = $("#state");
  p.textContent = text;
  p.className = "state-pill " + (cls || "");
}

$("#stop").addEventListener("click", () => { if (S) fetch(`/api/sessions/${S.id}/stop`, { method: "POST" }); });

const chat = $("#chat");
chat.addEventListener("scroll", () => {
  if (S) S.autoscroll = chat.scrollHeight - chat.scrollTop - chat.clientHeight < 80;
});
function scrollChat() { if (S && S.autoscroll) chat.scrollTop = chat.scrollHeight; }

function sys(content, extra) {
  const d = el("div", "sys" + (extra ? " " + extra : ""));
  if (content && content.__html) d.innerHTML = content.__html; else d.textContent = content;
  $("#chat-inner").appendChild(d);
  scrollChat();
  return d;
}

function handle(e) {
  S.lastT = Math.max(S.lastT, e.t || 0);
  switch (e.kind) {
    case "frame": return onFrame(e);
    case "log": return onLog(e);
    case "process": return onProcess(e);
    case "connected": return onConnected(e);
    case "start":
      S.start = e;
      setState("talking", "run");
      sys(raw(html`<span class="k">task of agent A</span> ${e.topic}`));
      return;
    case "turn_start": return onTurnStart(e);
    case "token": return onToken(e);
    case "cancel": return onCancel(e);
    case "turn_end": return onTurnEnd(e);
    case "decision": return onDecision(e);
    case "file": if (e.done && S.file) finishFile(e); return;
    case "attach": return onAttach(e);
    case "limit": return onLimit(e);
    case "done": return onDone(e);
    case "end": return onEnd(e);
  }
}

function onProcess(e) {
  S.procs[e.agent] = e.info;
  if (e.agent === "agent-a") {
    $("#peer-a").textContent = `${S.opts.model_a} · pid ${e.info.pid}`;
  } else {
    $("#peer-b").textContent = `${S.opts.model_b} · pid ${e.info.pid} · ${e.info.addr}`;
    sys(raw(html`Agent B is up as process <b>${e.info.pid}</b>, listening on <b>${e.info.addr}</b>`));
  }
}

function onLog(e) {
  S.logs.push(e);
  const who = e.agent === "agent-a" ? "a" : "b";
  const line = el("div", "logline");
  line.append(el("span", "dim", (e.t / 1000).toFixed(3)), el("span", "who " + who, e.agent), el("span", null, e.text));
  $("#logs").appendChild(line);
  if (/loading /.test(e.text)) {
    const model = e.text.replace(/^.*loading /, "");
    sys(raw(html`Agent ${who.toUpperCase()} is loading <b>${model}</b> into memory…`));
  }
}

function onConnected(e) {
  const c = (S.connected = e.info);
  $("#pipe-label").innerHTML = html`ABP · <b>${c.codec}</b> · ${c.addr}`;
  setState("connected", "run");
  const hello = S.frames.find((f) => f.agent === "agent-a" && f.sent && f.type === "HELLO");
  const caps = S.frames.find((f) => f.agent === "agent-a" && !f.sent && f.type === "CAPABILITIES");
  const hs = hello && caps ? ` in ${fmtMs(caps.t - hello.t)}` : "";
  sys(raw(html`<b>HELLO</b> → ← <b>HELLO+ACK</b>${hs} · codec ${c.codec} · windows ${fmtBytes(c.stream_window)} / ${fmtBytes(c.conn_window)} · up to ${c.max_streams} streams`));
  sys(raw(html`<b>CAPABILITIES</b> · ${c.skills.length} skills: ${c.skills.map((s) => s.name).join(", ")}`));
  if (c.ping_ms != null) sys(raw(html`<b>PING</b> round trip ${fmtMs(c.ping_ms)}`));
}

// ---- chat bubbles
function onTurnStart(e) {
  const who = e.agent.toLowerCase();
  const final = !!(e.info && e.info.final);
  const msg = el("div", "msg " + who + (final ? " final" : ""));
  const av = el("div", "avatar", e.agent === "B" ? "" : e.agent);
  if (e.agent === "B") {
    av.classList.add("photo-b");
    av.setAttribute("role", "img");
    av.setAttribute("aria-label", "Agent B");
  } else {
    av.style.background = `var(--${who})`;
  }
  const col = el("div", "col");
  const head = el("div", "head");
  head.append(el("span", "n", "Agent " + e.agent), el("span", null, "· " + e.model));
  head.append(el("span", "dim", final ? "· closing note, not sent to agent B" : e.agent === "A" ? "· generated locally" : `· via ABP stream ${e.stream}`));
  const bubble = el("div", "bubble");
  const typing = el("span", "typing");
  typing.append(el("i"), el("i"), el("i"));
  bubble.appendChild(typing);
  const foot = el("div", "foot");
  col.append(head, bubble, foot);
  msg.append(av, col);
  $("#chat-inner").appendChild(msg);
  const b = { msg, bubble, foot, text: null, caret: null, started: false };
  S.bubbles[e.agent + e.turn + (final ? "f" : "")] = b;
  if (e.agent === "A" && !final) S.lastA = b;
  else S.chatStreams[e.stream] = e.turn;
  scrollChat();
}

function bubbleOf(e) {
  return S.bubbles[e.agent + e.turn + "f"] || S.bubbles[e.agent + e.turn];
}
function onToken(e) {
  const b = bubbleOf(e);
  if (!b) return;
  if (!b.started) {
    b.started = true;
    b.bubble.innerHTML = "";
    b.text = document.createTextNode("");
    b.caret = el("span", "caret");
    b.bubble.append(b.text, b.caret);
    e.text = e.text.replace(/^\s+/, "");
  }
  b.text.data += e.text;
  scrollChat();
}

function onCancel(e) {
  S.cancel = e;
  const b = S.bubbles["B" + e.turn];
  if (b) {
    b.msg.classList.add("cut");
    b.foot.appendChild(el("span", "pill red", `✂ CANCEL sent after ${e.stats.chunks} tokens`));
  }
  packet("ab", true);
}

function onTurnEnd(e) {
  S.turns.push(e);
  const b = bubbleOf(e);
  if (!b) return;
  if (b.caret) b.caret.remove();
  b.bubble.innerHTML = "";
  b.bubble.appendChild(document.createTextNode(e.text));
  const st = e.stats;
  if (e.agent === "A") {
    b.foot.prepend(el("span", "pill", `${st.chunks} tokens · ${fmtMs(st.total_ms)} · local`));
  } else if (st.cancelled) {
    b.bubble.appendChild(el("span", "cut-tag", " …✂"));
    b.foot.innerHTML = "";
    b.foot.append(
      el("span", "pill red", `✂ CANCEL → CANCELLED in ${fmtMs(st.cancel_rtt_ms)}`),
      el("span", "pill", `model stopped after ${st.chunks} tokens`),
    );
  } else {
    b.foot.append(
      el("span", "pill", `${st.chunks} TASK_UPDATE frames`),
      el("span", "pill", `first token ${fmtMs(st.first_ms)}`),
      el("span", "pill", `${fmtMs(st.total_ms)} total`),
      el("span", "pill", `max gap ${fmtMs(st.max_gap_ms)}`),
    );
  }
  scrollChat();
}

// ---- agent A's decisions, the file, the end
function onDecision(e) {
  S.decisions.push(e);
  const i = e.info || {};
  const d = el("div", "decision" + (e.text === "end" ? " end" : ""));
  const opts = (i.options || []).map((o) => html`<span class="opt${o === e.text ? " on" : ""}">${o}</span>`).join("");
  d.innerHTML = html`<div class="dq"><span class="dl">◆ Agent A decides</span><span>${i.question || ""}</span></div>
    <div class="dopts">${raw(opts)}</div><div class="dr">${i.reason || ""}</div>`;
  $("#chat-inner").appendChild(d);
  scrollChat();
}
function startFile(f) {
  const total = S.opts.file;
  const card = el("div", "blob");
  card.innerHTML = html`<div class="row"><span><b>client-network.log</b> · requested by agent A · stream ${f.stream} · priority 7</span><span class="mono" data-p>0 / ${fmtBytes(total)}</span></div>
    <div class="bar"><i></i></div><div class="row" data-r style="margin-top:6px" hidden></div>`;
  $("#chat-inner").appendChild(card);
  S.file = { stream: f.stream, t: f.t, got: 0, frames: 0, card, lastT: f.t, done: null, total };
  scrollChat();
}
function fileData(f) {
  const fl = S.file;
  fl.got += f.len;
  fl.frames++;
  fl.lastT = f.t;
  $("[data-p]", fl.card).textContent = `${fmtBytes(fl.got)} / ${fmtBytes(fl.total)}`;
  $(".bar i", fl.card).style.width = Math.min(100, (100 * fl.got) / fl.total) + "%";
}
function finishFile(e) {
  const fl = S.file;
  fl.done = e;
  const r = $("[data-r]", fl.card);
  r.hidden = false;
  if (e.text) {
    r.textContent = "failed: " + e.text;
    return;
  }
  $(".bar i", fl.card).style.width = "100%";
  r.innerHTML = html`<span>${fl.frames} DATA frames in <b>${fmtMs(fl.lastT - fl.t)}</b>, beside the chat on the same connection</span>`;
}
function onAttach(e) {
  S.attach = e;
  const lines = (e.info && e.info.lines) || [];
  const d = el("div", "attach");
  d.innerHTML = html`<div class="dq"><span class="dl">◆ Agent A reads the log</span><span>the last ${lines.length} lines of ${e.text} (${fmtBytes(e.info.bytes)}) go into its context</span></div>
    <pre>${lines.join("\n")}</pre>`;
  $("#chat-inner").appendChild(d);
  scrollChat();
}
function onLimit(e) {
  S.limit = e;
  const what = e.text === "time" ? `${e.info.max_time_s} s` : `${e.info.max_rounds} rounds`;
  sys(raw(html`<b>Safety limit reached</b> · ${what}: agent A had not ended the task, so the session stops here`), "limit");
}
function onDone(e) {
  S.done = e;
  const i = e.info || {};
  if (i.ended_by === "agent") sys(raw(html`<b>Agent A ended the conversation</b> · ${i.reason}`), "ended");
}

// ---- frames
function onFrame(e) {
  const f = Object.assign({ t: e.t }, e.frame);
  S.frames.push(f);
  if (!f.sent) return; // the receiver's copy of a frame already counted
  S.sent.push(f);
  const dir = f.agent === "agent-a" ? "ab" : "ba";
  S.counts[f.type] = (S.counts[f.type] || 0) + 1;
  S.bytes[dir] += f.len + HEADER_LEN;
  if (f.stream) S.streams.add(f.stream);

  if (f.type === "TASK_REQUEST" && dir === "ab") {
    const skill = field(f.detail, "skill");
    if (skill === "file") startFile(f);
    if (skill === "chat" && S.lastA) {
      S.lastA.foot.appendChild(el("span", "pill req", `→ TASK_REQUEST "chat" · stream ${f.stream} · priority ${field(f.detail, "priority")} · ${field(f.detail, "body_len")} B body`));
    }
  }
  if (S.file && f.stream === S.file.stream && f.type === "DATA" && dir === "ba") fileData(f);

  addFeedRow(f, dir);
  packet(dir, f.type === "CANCEL");
  if (!S.dirty) {
    S.dirty = true;
    requestAnimationFrame(() => { S.dirty = false; updateTiles(); updateMix(); });
  }
}

const BULK = new Set(["DATA", "WINDOW_UPDATE"]);
function typeClass(t) {
  if (t === "TASK_REQUEST") return "req";
  if (t === "CANCEL") return "cancel";
  if (t === "ERROR") return "error";
  if (t === "RST_STREAM") return "rst";
  if (t === "TASK_UPDATE" || t === "DATA") return "";
  return "ctl";
}
function addFeedRow(f, dir) {
  const feed = $("#feed");
  const row = el("div", "fr" + (f.type === "CANCEL" || f.type === "ERROR" ? " hl" : ""));
  if (BULK.has(f.type)) row.dataset.bulk = "1";
  if ($("#hide-bulk").checked && row.dataset.bulk) row.hidden = true;
  const flags = f.flags ? `[${f.flags}] ` : "";
  row.append(
    el("span", "t", (f.t / 1000).toFixed(3)),
    el("span", "d " + dir, dir === "ab" ? "A→B" : "B→A"),
    el("span", "ty " + typeClass(f.type), f.type),
    el("span", "s", f.stream ? "#" + f.stream : "—"),
    el("span", "x", `${f.len} B ${flags}${f.detail || ""}`),
  );
  row.title = `${f.type} on stream ${f.stream}, ${f.len} B payload\n${f.detail || ""}`;
  feed.appendChild(row);
  while (feed.childElementCount > 800) feed.firstElementChild.remove();
  if (feedPinned) feed.scrollTop = feed.scrollHeight;
}
// The feed follows new frames until the user scrolls up, and again once
// they scroll back to the bottom.
let feedPinned = true;
$("#feed").addEventListener("scroll", () => {
  const f = $("#feed");
  feedPinned = f.scrollHeight - f.scrollTop - f.clientHeight < 40;
});
$("#hide-bulk").addEventListener("change", (e) => {
  for (const r of document.querySelectorAll("#feed .fr[data-bulk]")) r.hidden = e.target.checked;
});
segmented("feed-tab", "feedTab", false, (v) => { $("#feed").hidden = v !== "frames"; $("#logs").hidden = v !== "logs"; });

function updateTiles() {
  $("#t-frames").textContent = S.sent.length;
  for (const k of ["ab", "ba"]) {
    const [v, u] = bytesParts(S.bytes[k]);
    $("#t-" + k).innerHTML = html`${v}<span class="u">${u}</span>`;
  }
  $("#t-streams").textContent = S.streams.size;
}
const TYPE_ORDER = ["TASK_UPDATE", "DATA", "TASK_REQUEST", "WINDOW_UPDATE", "HELLO", "CAPABILITIES", "PING", "CANCEL", "ERROR", "RST_STREAM", "GOAWAY"];
function updateMix() {
  const mix = $("#mix");
  const max = Math.max(1, ...Object.values(S.counts));
  mix.innerHTML = "";
  for (const t of TYPE_ORDER) {
    const n = S.counts[t];
    if (!n) continue;
    const r = el("div", "r");
    const track = el("div", "track");
    const bar = el("i");
    bar.style.width = (100 * n) / max + "%";
    if (t === "CANCEL" || t === "ERROR") bar.style.background = "var(--critical)";
    track.appendChild(bar);
    r.append(el("span", null, t), track, el("span", "c", n));
    mix.appendChild(r);
  }
}

function packet(dir, cut) {
  const now = performance.now();
  if (!cut && now - S.lastPkt[dir] < 45) return;
  S.lastPkt[dir] = now;
  const pipe = $("#pipe");
  const p = el("i", "pkt " + (cut ? "cut" : dir));
  pipe.appendChild(p);
  const w = pipe.clientWidth - (cut ? 12 : 8);
  const [from, to] = dir === "ab" ? [0, w] : [w, 0];
  const a = p.animate([{ transform: `translateX(${from}px)` }, { transform: `translateX(${to}px)` }], { duration: cut ? 900 : 600, easing: "cubic-bezier(.4,0,.2,1)" });
  a.onfinish = () => p.remove();
}

function onEnd(e) {
  S.end = e;
  clearInterval(clockTimer);
  $("#clock").textContent = (S.lastT / 1000).toFixed(1) + " s";
  $("#stop").hidden = true;
  if (es) es.close();
  const info = e.info || {};
  if (info.error) {
    setState("failed", "fail");
    sys(raw(html`<b>Session failed:</b> ${info.error}`)).style.cssText = "border-color:rgba(220,60,61,.5);color:#ffb3b3;border-radius:12px";
  } else if (info.stopped) {
    setState("stopped");
    sys("Session stopped.");
  } else {
    setState("finished");
  }
  if (S.turns.length) {
    tab("report").disabled = false;
    buildReport();
    const cta = el("div", "sys");
    cta.style.cssText = "padding:10px 12px 10px 18px; gap:14px";
    const di = (S.done && S.done.info) || {};
    const how = di.ended_by === "agent" ? "ended by agent A" : di.ended_by === "limit" ? "ended by the safety limit" : info.error ? "partial session" : "stopped";
    cta.innerHTML = html`<span>Session ${how}: ${S.turns.filter((t) => t.agent === "B").length} replies over ABP, ${S.sent.length} frames</span>`;
    const btn = el("button", "btn", "View the session report →");
    btn.style.cssText = "padding:8px 16px;font-size:13.5px";
    btn.addEventListener("click", () => { show("report"); $("#report").scrollTop = 0; });
    cta.appendChild(btn);
    $("#chat-inner").appendChild(cta);
    scrollChat();
  }
}

// ----------------------------------------------------------------- report
function buildReport() {
  const o = S.opts;
  const bTurns = S.turns.filter((t) => t.agent === "B");
  const rounds = bTurns.length;
  const info = (S.end && S.end.info) || {};
  const doneInfo = (S.done && S.done.info) || {};
  const ended = doneInfo.ended_by === "agent" ? "ended by agent A" : doneInfo.ended_by === "limit" ? "ended by the safety limit" : "";
  $("#r-title").textContent = info.error ? "Session report (incomplete)" : info.stopped ? "Session report (stopped)" : "Session complete";
  $("#r-sub").textContent = `${o.model_a} (A) ⇄ ${o.model_b} (B) · ${rounds} round${rounds === 1 ? "" : "s"}${ended ? " · " + ended : ""} · task: “${(S.start && S.start.topic) || o.task}”`;

  const convMs = (S.done ? S.done.t : S.lastT) - (S.start ? S.start.t : 0);
  const totalBytes = S.bytes.ab + S.bytes.ba;
  const ttfts = bTurns.map((t) => t.stats.first_ms).filter((x) => x > 0);
  const avgTtft = ttfts.length ? ttfts.reduce((a, b) => a + b, 0) / ttfts.length : null;
  const cancelled = bTurns.find((t) => t.stats.cancelled);
  const kpis = [
    [msParts(convMs), "conversation"],
    [[String(S.sent.length), ""], "frames on the wire"],
    [bytesParts(totalBytes), "bytes on the wire"],
    [[String(S.streams.size), ""], "streams on 1 TCP connection"],
    [msParts(avgTtft), "avg. first token from B"],
    cancelled ? [msParts(cancelled.stats.cancel_rtt_ms), "CANCEL → CANCELLED"] : [[String(bTurns.reduce((a, t) => a + t.stats.chunks, 0)), ""], "tokens streamed by B"],
  ];
  $("#kpis").innerHTML = kpis.map(([[v, u], l]) => html`<div class="kpi"><div class="v">${v}<span class="u">${u}</span></div><div class="l">${l}</div></div>`).join("");

  // Protocol moments.
  const m = [];
  const pa = S.procs["agent-a"], pb = S.procs["agent-b"];
  if (pa && pb) {
    m.push(["⧉", "Two processes, one connection",
      html`Agent A (pid <b>${pa.pid}</b>, the web server) and agent B (pid <b>${pb.pid}</b>) are separate processes. Everything between them crossed one TCP connection to <b>${pb.addr}</b>.`]);
  }
  const hello = S.frames.find((f) => f.agent === "agent-a" && f.sent && f.type === "HELLO");
  const caps = S.frames.find((f) => f.agent === "agent-a" && !f.sent && f.type === "CAPABILITIES");
  if (S.connected && hello && caps) {
    const c = S.connected;
    m.push(["⇆", "Handshake",
      html`HELLO, HELLO+ACK and CAPABILITIES took <b>${fmtMs(caps.t - hello.t)}</b>. Agreed: codec <b>${c.codec}</b>, windows <b>${fmtBytes(c.stream_window)}</b> per stream and <b>${fmtBytes(c.conn_window)}</b> per connection, up to <b>${c.max_streams}</b> streams; agent B offered <b>${c.skills.length}</b> skills.`]);
  }
  if (bTurns.length) {
    const chunks = bTurns.reduce((a, t) => a + t.stats.chunks, 0);
    const gap = Math.max(...bTurns.map((t) => t.stats.max_gap_ms));
    m.push(["≋", "Token streaming",
      html`Agent B's replies arrived as <b>${chunks}</b> TASK_UPDATE frames, one per piece the model generated: first token after <b>${fmtMs(avgTtft)}</b> on average, never more than <b>${fmtMs(gap)}</b> between two tokens.`]);
  }
  const fileAsk = S.decisions.find((d) => d.text === "request_file");
  const endDec = S.decisions.find((d) => d.text === "end");
  if (S.decisions.length) {
    const parts = [];
    if (fileAsk) parts.push(html`asked agent B for the log in round <b>${fileAsk.turn}</b> (“${fileAsk.info.reason}”)`);
    else if (o.file) parts.push(html`never asked for the log`);
    if (endDec) parts.push(html`ended the conversation in round <b>${endDec.turn}</b> once agent B proposed a concrete fix`);
    else if (S.limit) parts.push(html`did not end it: the safety limit (<b>${S.limit.text === "time" ? S.limit.info.max_time_s + " s" : S.limit.info.max_rounds + " rounds"}</b>) did`);
    m.push(["◆", "Agent A's own decisions",
      html`Agent A's model made <b>${S.decisions.length}</b> decisions. It ${raw(parts.join(", and "))}.`]);
  }
  if (S.file && S.file.done && !S.file.done.text) {
    const during = bTurns.find((t) => t.turn === (fileAsk ? fileAsk.turn : 1));
    m.push(["⇅", "Priority and multiplexing",
      html`The <b>${fmtBytes(S.file.total)}</b> log crossed on stream <b>${S.file.stream}</b> (priority 7) as <b>${S.file.frames}</b> DATA frames in <b>${fmtMs(S.file.lastT - S.file.t)}</b>, on the same connection as the chat${during ? raw(html` (stream <b>${during.stream}</b>, priority 0; longest pause in that reply: <b>${fmtMs(during.stats.max_gap_ms)}</b>)`) : ""}.`]);
  }
  if (cancelled) {
    m.push(["✂", "Cancellation",
      html`Agent A sent CANCEL on stream <b>${cancelled.stream}</b> after <b>${cancelled.stats.chunks}</b> tokens. Agent B answered CANCELLED <b>${fmtMs(cancelled.stats.cancel_rtt_ms)}</b> later and stopped its model mid-sentence.`]);
  }
  const upd = S.sent.filter((f) => f.type === "TASK_UPDATE" && f.agent === "agent-b" && field(f.detail, "text"));
  if (upd.length) {
    const avg = upd.reduce((a, f) => a + f.len, 0) / upd.length;
    m.push(["{ }", "Compact frames",
      html`With <b>MessagePack</b>, a token's TASK_UPDATE carried <b>${avg.toFixed(1)} B</b> of payload on average, plus the <b>11-byte</b> header.`]);
  }
  $("#moments").innerHTML = m.map(([icon, h, p]) => html`<div class="card moment"><div class="icon">${icon}</div><div><h4>${h}</h4><p>${raw(p)}</p></div></div>`).join("");

  drawTimeline();

  // Turns table.
  const rows = S.turns.map((t) => {
    const st = t.stats;
    const where = t.agent === "A" ? (t.info && t.info.final ? "local · closing note" : "local") : `ABP stream ${t.stream}`;
    const note = st.cancelled ? ` <span class="pill red">cancelled</span>` : "";
    return html`<tr><td class="num">${t.turn}</td><td><span class="who-dot ${t.agent.toLowerCase()}">${t.agent}</span></td><td>${where}${raw(note)}</td>
      <td class="num">${st.chunks}</td><td class="num">${fmtMs(st.first_ms)}</td><td class="num">${fmtMs(st.total_ms)}</td><td class="num">${fmtMs(st.max_gap_ms)}</td></tr>`;
  });
  $("#turns-table").innerHTML = `<thead><tr><th class="num">#</th><th>Agent</th><th>Where</th><th class="num">Tokens</th><th class="num">First</th><th class="num">Total</th><th class="num">Max gap</th></tr></thead><tbody>${rows.join("")}</tbody>`;

  // Frame types table.
  const by = {};
  for (const f of S.sent) {
    const r = (by[f.type] = by[f.type] || { n: 0, ab: 0, ba: 0 });
    r.n++;
    r[f.agent === "agent-a" ? "ab" : "ba"] += f.len + HEADER_LEN;
  }
  const trows = TYPE_ORDER.filter((t) => by[t]).map((t) => {
    const r = by[t];
    return html`<tr><td class="mono" style="font-size:12.5px">${t}</td><td class="num">${r.n}</td><td class="num">${r.ab ? fmtBytes(r.ab) : "—"}</td><td class="num">${r.ba ? fmtBytes(r.ba) : "—"}</td></tr>`;
  });
  $("#types-table").innerHTML = `<thead><tr><th>Type</th><th class="num">Frames</th><th class="num">A → B</th><th class="num">B → A</th></tr></thead><tbody>${trows.join("")}
    <tr><td><b>Total</b></td><td class="num"><b>${S.sent.length}</b></td><td class="num"><b>${fmtBytes(S.bytes.ab)}</b></td><td class="num"><b>${fmtBytes(S.bytes.ba)}</b></td></tr></tbody>`;

  const dir = (cfg && cfg.log_dir) || "logs";
  $("#files").innerHTML = cfg && cfg.log_dir
    ? html`Also appended to <code>${dir}/conversation.md</code> and <code>${dir}/abp-trace.log</code>.`
    : "";
}

function streamLabel(id) {
  if (id === 0) return "0 · connection";
  if (S.file && id === S.file.stream) return `${id} · file · p7`;
  if (S.chatStreams[id] != null) return `${id} · chat · round ${S.chatStreams[id]}`;
  return String(id);
}

function niceStep(span, target) {
  const raw = span / target;
  const p = Math.pow(10, Math.floor(Math.log10(raw)));
  for (const m of [1, 2, 5, 10]) if (m * p >= raw) return m * p;
  return 10 * p;
}

function drawTimeline() {
  const wrap = $("#timeline");
  wrap.innerHTML = "";
  const frames = S.sent;
  if (!frames.length) return;
  const ids = [...new Set(frames.map((f) => f.stream))].sort((a, b) => a - b);
  const W = Math.max(600, wrap.clientWidth || 1000);
  const hasCut = frames.some((f) => f.type === "CANCEL");
  const labelW = 150, padR = hasCut ? 84 : 16, rowH = 30, top = 8, axisH = 28; // room for "✂ CANCEL" past the last frame
  const H = top + ids.length * rowH + axisH;
  const t0 = Math.min(...frames.map((f) => f.t));
  const t1 = Math.max(...frames.map((f) => f.t));
  const span = Math.max(1, t1 - t0);
  const x = (t) => labelW + ((t - t0) / span) * (W - labelW - padR);
  const yRow = (id) => top + ids.indexOf(id) * rowH;

  const s = svg("svg", { viewBox: `0 0 ${W} ${H}`, width: W, height: H, role: "img", "aria-label": "Frames per stream over time" });
  // Grid + axis.
  const step = niceStep(span, 8);
  for (let v = 0; v <= span + 1e-9; v += step) {
    const gx = x(t0 + v);
    s.appendChild(svg("line", { x1: gx, x2: gx, y1: top, y2: top + ids.length * rowH, stroke: "var(--grid)", "stroke-width": 1 }));
    const lbl = svg("text", { x: gx, y: H - 8, fill: "var(--text-3)", "font-size": 11, "text-anchor": "middle", "font-family": "var(--mono)" });
    lbl.textContent = step >= 1000 ? (v / 1000).toFixed(step >= 1000 && step % 1000 === 0 ? 0 : 1) + " s" : Math.round(v) + " ms";
    s.appendChild(lbl);
  }
  s.appendChild(svg("line", { x1: labelW, x2: W - padR, y1: top + ids.length * rowH, y2: top + ids.length * rowH, stroke: "var(--axis)", "stroke-width": 1 }));

  for (const id of ids) {
    const y = yRow(id);
    const lab = svg("text", { x: 0, y: y + rowH / 2 + 4, fill: "var(--text-2)", "font-size": 12, "font-family": "var(--mono)" });
    lab.textContent = streamLabel(id);
    s.appendChild(lab);
    const fs = frames.filter((f) => f.stream === id);
    if (id !== 0 && fs.length) {
      const a = x(Math.min(...fs.map((f) => f.t))), b = x(Math.max(...fs.map((f) => f.t)));
      s.appendChild(svg("rect", { x: a - 2, y: y + 6, width: Math.max(4, b - a + 4), height: rowH - 12, rx: 4, fill: "var(--surface-3)", opacity: 0.7 }));
    }
    for (const f of fs) {
      const isCut = f.type === "CANCEL";
      const h = isCut ? rowH - 4 : rowH - 14;
      s.appendChild(svg("rect", {
        x: x(f.t) - (isCut ? 2 : 1), y: y + (rowH - h) / 2, width: isCut ? 4 : 2, height: h, rx: 1,
        fill: isCut ? "var(--critical)" : f.agent === "agent-a" ? "var(--a)" : "var(--b)",
      }));
      if (isCut) {
        const tt = svg("text", { x: W - padR + 8, y: y + rowH / 2 + 4, fill: "#ff9c9c", "font-size": 11, "font-weight": 700, "font-family": "var(--mono)" });
        tt.textContent = "✂ CANCEL";
        s.appendChild(tt);
        s.appendChild(svg("line", { x1: x(f.t) + 3, x2: W - padR + 4, y1: y + rowH / 2, y2: y + rowH / 2, stroke: "var(--critical)", "stroke-width": 1, "stroke-dasharray": "2 2" }));
      }
    }
  }
  const cross = svg("line", { y1: top, y2: top + ids.length * rowH, stroke: "var(--text-3)", "stroke-width": 1, "stroke-dasharray": "3 3", visibility: "hidden" });
  s.appendChild(cross);
  wrap.appendChild(s);

  const tip = el("div", "tip");
  tip.hidden = true;
  wrap.appendChild(tip);
  s.addEventListener("mousemove", (ev) => {
    const r = s.getBoundingClientRect();
    const mx = ((ev.clientX - r.left) / r.width) * W;
    const my = ((ev.clientY - r.top) / r.height) * H;
    const id = ids[Math.floor((my - top) / rowH)];
    if (id == null || mx < labelW) { tip.hidden = true; cross.setAttribute("visibility", "hidden"); return; }
    let best = null, bd = 1e9;
    for (const f of frames) {
      if (f.stream !== id) continue;
      const d = Math.abs(x(f.t) - mx);
      if (d < bd) { bd = d; best = f; }
    }
    if (!best || bd > 10) { tip.hidden = true; cross.setAttribute("visibility", "hidden"); return; }
    cross.setAttribute("x1", x(best.t));
    cross.setAttribute("x2", x(best.t));
    cross.setAttribute("visibility", "visible");
    tip.innerHTML = html`<div><b>${best.type}</b> <span class="dim">·</span> ${best.agent === "agent-a" ? "A → B" : "B → A"} <span class="dim">·</span> stream ${best.stream}</div>
      <div class="dim">${(best.t / 1000).toFixed(3)} s · ${best.len} B payload</div>${best.detail ? raw(html`<div>${best.detail.slice(0, 90)}</div>`) : ""}`;
    tip.hidden = false;
    const px = (x(best.t) / W) * r.width;
    const left = Math.min(px + 12, r.width - tip.offsetWidth - 4);
    tip.style.left = Math.max(0, left) + "px";
    tip.style.top = ((yRow(id) + rowH) / H) * r.height + 4 + "px";
  });
  s.addEventListener("mouseleave", () => { tip.hidden = true; cross.setAttribute("visibility", "hidden"); });
}
window.addEventListener("resize", () => { if (S && !$("#report").hidden && S.end) drawTimeline(); });
for (const b of document.querySelectorAll('.tabs button[data-view="report"]')) b.addEventListener("click", () => { if (S && S.end) setTimeout(drawTimeline, 0); });

// ---- downloads
function download(name, text, type) {
  const a = el("a");
  a.href = URL.createObjectURL(new Blob([text], { type }));
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
const stamp = () => new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-");
$("#dl-md").addEventListener("click", () => {
  const o = S.opts;
  let md = `# ABP demo conversation\n\n**Task of agent A:** ${(S.start && S.start.topic) || o.task}  \n**Agent A:** ${o.model_a}, local · **Agent B:** ${o.model_b}, over ABP\n\n`;
  const items = [...S.turns.map((t) => ({ t: t.t, k: "turn", e: t })), ...S.decisions.map((d) => ({ t: d.t, k: "decision", e: d }))];
  if (S.attach) items.push({ t: S.attach.t, k: "attach", e: S.attach });
  items.sort((a, b) => a.t - b.t);
  for (const { k, e: t } of items) {
    if (k === "decision") { md += `> ◆ *Agent A decides:* ${t.info.question} → **${t.text}** (${t.info.reason})\n\n`; continue; }
    if (k === "attach") { md += `> ◆ *Agent A received ${t.text} and read its last ${t.info.lines.length} lines.*\n\n`; continue; }
    const st = t.stats;
    if (t.agent === "A" && t.info && t.info.final) md += `**Agent A** *(closing note, not sent)*: ${t.text}\n\n`;
    else if (t.agent === "A") md += `**Agent A:** ${t.text}\n\n`;
    else if (st.cancelled) md += `**Agent B:** ${t.text} … ✂ *(cancelled by agent A after ${st.chunks} tokens; CANCELLED in ${fmtMs(st.cancel_rtt_ms)})*\n\n`;
    else md += `**Agent B:** ${t.text}  \n<sub>ABP stream ${t.stream}, ${st.chunks} TASK_UPDATE frames, first token after ${fmtMs(st.first_ms)}, ${fmtMs(st.total_ms)} in total</sub>\n\n`;
  }
  const di = (S.done && S.done.info) || {};
  if (di.ended_by) md += `*Ended by ${di.ended_by === "agent" ? "agent A" : "the safety limit"}: ${di.reason}.*\n`;
  download(`abp-conversation-${stamp()}.md`, md, "text/markdown");
});
$("#dl-trace").addEventListener("click", () => {
  const lines = S.frames.map((f) => `${(f.t / 1000).toFixed(6).padStart(11)} ${f.agent} ${f.sent ? "->" : "<-"} ${f.type.padEnd(13)} stream=${String(f.stream).padEnd(3)} len=${String(f.len).padEnd(5)} ${f.flags ? "[" + f.flags + "] " : ""}${f.detail || ""}`);
  download(`abp-frames-${stamp()}.log`, lines.join("\n") + "\n", "text/plain");
});
$("#again").addEventListener("click", () => { show("setup"); loadConfig(); });

loadConfig();
