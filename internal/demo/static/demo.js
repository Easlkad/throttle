// throttle demo: polls this session's state, posts the buttons with fetch
// and draws each algorithm's timeline. Every number shown comes from the
// server; the script only moves the time axis between polls.
"use strict";
(() => {
  const POLL_MS = 250;
  const lanes = [...document.querySelectorAll(".lane")].map((el) => ({
    el, key: el.dataset.key, canvas: el.querySelector("canvas"),
    f: Object.fromEntries([...el.querySelectorAll("[data-field]")].map((x) => [x.dataset.field, x])),
  }));
  const notice = document.getElementById("notice");
  const selfLeft = document.getElementById("self-left");
  const edgeButton = document.getElementById("edge");
  const edgeLabel = edgeButton.innerHTML;
  let snap = null, events = [], seq = 0, offset = null, pausedUntil = 0, timer = 0, colors = {};

  function readColors() {
    const s = getComputedStyle(document.documentElement);
    for (const k of ["ok", "bad", "wait", "line", "muted", "accent", "window", "text"]) colors[k] = s.getPropertyValue("--" + k).trim();
  }
  readColors();
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", readColors);

  function say(msg) {
    notice.hidden = !msg;
    notice.textContent = msg || "";
  }

  function budget(res) {
    const left = res.headers.get("RateLimit-Remaining"), limit = res.headers.get("RateLimit-Limit");
    if (left !== null && limit !== null) selfLeft.textContent = ` Your budget right now: ${left} of ${limit} requests.`;
  }

  // apply takes a snapshot from the server.
  function apply(s) {
    snap = s;
    const d = s.now - Date.now();
    offset = offset === null ? d : offset * 0.8 + d * 0.2;
    for (const e of s.events) if (e.seq > seq) events.push(e);
    seq = Math.max(seq, s.seq);
    const cut = s.now - s.spanMs - 1000;
    while (events.length && events[0].at < cut) events.shift();

    document.getElementById("rule").textContent = `${s.limit} requests per ${s.windowMs / 1000}s`;
    document.getElementById("span").textContent = s.spanMs / 1000;
    for (const x of document.querySelectorAll("[data-limit]")) x.textContent = s.limit;
    for (const b of document.querySelectorAll(".stream .chip")) b.setAttribute("aria-pressed", String(Number(b.value) === s.stream));
    if (s.edgeAt > s.now) {
      edgeButton.disabled = true;
      edgeButton.textContent = `Window edge: second burst in ${((s.edgeAt - s.now) / 1000).toFixed(1)} s`;
    } else if (edgeButton.disabled) {
      edgeButton.disabled = false;
      edgeButton.innerHTML = edgeLabel;
    }
    s.algos.forEach((a, i) => {
      const f = lanes[i].f;
      f.bar.max = s.limit;
      f.bar.value = a.used;
      f.bar.textContent = `${a.used} / ${s.limit}`;
      f.bar.classList.toggle("full", a.remaining === 0);
      f.used.textContent = fmt(a.used);
      f.next.textContent = a.remaining > 0 ? `${a.remaining} more would pass` : `next passes in ${secs(a.retryMs)}`;
      f.detail.textContent = a.detail;
      lanes[i].view = a;
    });
  }

  const fmt = (x) => (Math.floor(x * 10 + 1e-9) / 10).toString();
  const secs = (ms) => (ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`);

  async function request(url, init) {
    const res = await fetch(url, { ...init, headers: { Accept: "application/json" }, credentials: "same-origin" });
    budget(res);
    let body = null;
    try { body = await res.json(); } catch { /* not JSON */ }
    if (res.ok) {
      say("");
      return body;
    }
    if (res.status === 429) {
      const wait = Number(res.headers.get("Retry-After") || 2);
      pausedUntil = Date.now() + wait * 1000;
    }
    say((body && body.error) || `The server answered ${res.status}.`);
    return null;
  }

  async function poll() {
    clearTimeout(timer);
    if (document.visibilityState !== "visible") return;
    if (Date.now() >= pausedUntil) {
      try {
        const s = await request(`/state?since=${seq}`);
        if (s) apply(s);
      } catch {
        say("Lost the connection to the server; retrying.");
      }
    }
    timer = setTimeout(poll, POLL_MS);
  }

  document.addEventListener("submit", async (ev) => {
    const form = ev.target;
    ev.preventDefault();
    const submitter = ev.submitter;
    const action = (submitter && submitter.getAttribute("formaction")) || form.getAttribute("action");
    const data = new FormData(form, submitter);
    const fresh = action === "/config" || action === "/reset";
    if (fresh) {
      events = [];
    }
    data.set("since", fresh ? "0" : String(seq));
    try {
      const s = await request(action, { method: "POST", body: new URLSearchParams(data) });
      if (s) apply(s);
    } catch {
      say("Could not reach the server.");
    }
  });

  document.addEventListener("visibilitychange", poll);

  function draw() {
    requestAnimationFrame(draw);
    if (!snap) return;
    const now = Date.now() + offset, span = snap.spanMs, t0 = now - span, win = snap.windowMs;
    for (const [i, lane] of lanes.entries()) {
      const c = lane.canvas, dpr = window.devicePixelRatio || 1;
      const W = Math.round(c.clientWidth * dpr), H = Math.round(c.clientHeight * dpr);
      if (!W || !H) continue;
      if (c.width !== W || c.height !== H) { c.width = W; c.height = H; }
      const g = c.getContext("2d");
      g.clearRect(0, 0, W, H);
      const x = (t) => ((t - t0) / span) * W;
      const v = lane.view;

      // Windows: the fixed window's current window, the sliding ones' last
      // Window, and the boundaries the two window counters use.
      g.fillStyle = colors.window;
      if (v.key === "fixed") g.fillRect(x(v.windowStart), 0, W - x(v.windowStart), H);
      if (v.key === "log" || v.key === "counter") g.fillRect(x(now - win), 0, W - x(now - win), H);
      if (v.key === "fixed" || v.key === "counter") {
        g.fillStyle = colors.accent;
        for (let b = Math.ceil(t0 / win) * win; b <= now; b += win) g.fillRect(Math.round(x(b)), 0, Math.max(1, dpr), H);
      }

      // Each arrival is a column of cells, one per request.
      const pad = 4 * dpr, cell = Math.min(10 * dpr, (H - 2 * pad) / snap.limit), cw = Math.max(2, 3 * dpr);
      let ok = 0, denied = 0;
      for (const e of events) {
        if (e.at < t0) continue;
        const allowed = e.allowed[i], delayed = e.delayed[i];
        ok += allowed;
        denied += e.n - allowed;
        const left = x(e.at) - cw / 2;
        for (let k = 0; k < e.n; k++) {
          g.fillStyle = k < allowed - delayed ? colors.ok : k < allowed ? colors.wait : colors.bad;
          g.fillRect(left, H - pad - (k + 1) * cell + 1, cw, Math.max(1, cell - 1));
        }
      }
      lane.f.tally.textContent = `${ok} allowed · ${denied} denied`;
      g.fillStyle = colors.muted;
      g.fillRect(W - Math.max(1, dpr), 0, Math.max(1, dpr), H);
    }
  }

  poll();
  requestAnimationFrame(draw);
})();
