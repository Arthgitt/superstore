const $ = (id) => document.getElementById(id);
const fmt = (n) => Math.round(n).toLocaleString("en-US");
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const calm = matchMedia("(prefers-reduced-motion: reduce)").matches;

/* The shelf: one stack of boxes for each column of the trades table. */
{
  const ink = "#17130d", W = 100, H = 72;
  const cols = [["ts", "#d5191c", "#a81013", "#fff"], ["sym", "#fff", "#dcd7cc", ink], ["px", "#17130d", "#000", "#fff"], ["qty", "#cf9550", "#a86f31", ink], ["side", "#fff", "#dcd7cc", "#d5191c"]];
  const tall = [4, 3, 4, 2, 3];
  let s = `<rect x="0" y="0" width="600" height="330" fill="#e9b800"/><rect x="0" y="0" width="600" height="26" fill="#c99c00"/>`;
  cols.forEach(([name, face, dark, text], c) => {
    const x = 18 + c * 116;
    s += `<rect x="${x + 10}" y="${330 - tall[c] * H + 8}" width="${W + 6}" height="${tall[c] * H - 8}" fill="#c99c00"/>`;
    for (let r = 0; r < tall[c]; r++) {
      const y = 330 - (r + 1) * H;
      s += `<g stroke="${ink}" stroke-width="2.5" stroke-linejoin="round"><rect x="${x}" y="${y}" width="${W}" height="${H}" fill="${face}"/><rect x="${x + W - 14}" y="${y}" width="14" height="${H}" fill="${dark}"/></g>
      <text x="${x + 10}" y="${y + 36}" font-size="32" font-weight="850" style="font-stretch:72%" fill="${text}">${name}</text>
      <path d="M${x + 11} ${y + 50}h${50 - r * 7}M${x + 11} ${y + 59}h${30 + r * 6}" stroke="${text}" stroke-width="4" opacity=".55"/>`;
    }
  });
  $("shelf").innerHTML = s;
}

/* The race. Service times come from the measured throughput, slowed 300x. */
{
  const SLOW = 300, N = [1, 4, 16, 64];
  const M = {
    plain: [[765.1, 2.6, 1], [2410.9, 3.4, 1], [2772.3, 13.8, 1], [3160.6, 56.1, 1]],
    group: [[425, 3.9, 1], [853.6, 7.1, 2], [3073.6, 7.4, 8], [6454.4, 17.5, 31.5]],
  };
  const goods = ["#d5191c", "#ffd21c", "#cf9550", "#17130d", "#fff"];
  const lanes = [["plain", $("lanePlain")], ["group", $("laneGroup")]].map(([mode, el]) => ({ mode, el, cv: el.querySelector("canvas") }));
  let step = 3, playing = !calm, last = 0;

  function reset(l) {
    const n = N[step];
    l.size = l.mode === "plain" ? 1 : Math.max(1, n / 2);
    l.trip = (SLOW * l.size) / M[l.mode][step][0];
    l.t = 0; l.done = 0; l.flash = 0;
    l.carts = Array.from({ length: n }, (_, i) => ({ id: i, x: null, y: null }));
    l.busy = l.carts.slice(0, l.size);
    l.wait = l.carts.slice(l.size);
  }
  function measure(l) {
    const dpr = Math.min(devicePixelRatio || 1, 2), w = l.cv.clientWidth, h = l.cv.clientHeight;
    if (l.cv.width !== Math.round(w * dpr) || l.cv.height !== Math.round(h * dpr)) { l.cv.width = Math.round(w * dpr); l.cv.height = Math.round(h * dpr); }
    l.w = w; l.h = h; l.dpr = dpr;
    const n = N[step];
    l.rows = n <= 4 ? 1 : 4;
    l.cell = Math.min((h - 40) / l.rows * 1.35, (w - 60) / (Math.ceil(n / l.rows) + 2.2), l.rows === 1 ? 96 : 56);
  }
  // Slot i of a block whose front edge is at x, filled front to back.
  const slot = (l, i, x) => {
    const c = Math.floor(i / l.rows), k = i % l.rows, r = l.size === 1 && c % 2 ? l.rows - 1 - k : k, ch = l.cell / 1.35;
    return [x - (c + 0.5) * l.cell, 28 + (l.h - 36) / 2 + (r - (l.rows - 1) / 2) * ch];
  };
  function cart(g, x, y, c, id, lit) {
    const w = c * 0.78, h = w * 0.62;
    g.save(); g.translate(x - w / 2, y - h / 2);
    g.lineWidth = Math.max(1, c / 26); g.strokeStyle = "#17130d";
    g.fillStyle = lit ? "#ffd21c" : "#fff";
    g.beginPath(); g.moveTo(w * 0.16, 0); g.lineTo(w, h * 0.1); g.lineTo(w, h * 0.9); g.lineTo(w * 0.16, h); g.closePath(); g.fill();
    for (let k = 0; k < 3; k++) { g.fillStyle = goods[(id * 3 + k * 2 + (id >> 2)) % 5]; g.fillRect(w * (0.26 + k * 0.23), h * (k % 2 ? 0.46 : 0.2), w * 0.19, h * 0.36); }
    g.stroke();
    g.beginPath(); g.moveTo(w * 0.03, h * 0.08); g.lineTo(w * 0.03, h * 0.92); g.lineWidth *= 2.2; g.strokeStyle = "#d5191c"; g.stroke();
    g.restore();
  }
  function draw(l, dt) {
    measure(l);
    const g = l.cv.getContext("2d"), tillX = l.w - Math.max(30, l.cell * 0.9), front = tillX - 6;
    const blockCols = Math.ceil(l.size / l.rows), queueX = front - blockCols * l.cell - Math.max(10, l.cell * 0.35);
    g.setTransform(l.dpr, 0, 0, l.dpr, 0, 0); g.clearRect(0, 0, l.w, l.h);
    g.fillStyle = "#ffd21c"; g.fillRect(queueX + 4, 28, front - queueX, l.h - 36);
    g.fillStyle = "#17130d"; g.font = "600 14px Archivo, sans-serif"; g.textBaseline = "middle";
    g.textAlign = "right"; g.fillText("Committing", tillX - 2, 15);
    if (l.wait.length && queueX > 130) g.fillText("Waiting", queueX - 6 - Math.max(0, 84 - (front - queueX)), 15);
    g.textAlign = "left"; g.fillText(`${fmt(l.done)} done`, 12, 15);
    const k = 1 - Math.exp(-dt * 20);
    const go = (c, [x, y]) => {
      if (c.x == null) { c.x = x; c.y = y; c.in = 1; }
      c.in = Math.min(1, c.in + dt * 5);
      if (c.out) { c.x += dt * l.w * 1.4; if (c.x > l.w + l.cell) { c.out = false; c.x = Math.max(-l.cell, x - l.cell * 4); c.y = y; c.in = 0; } return; }
      c.x += (x - c.x) * k; c.y += (y - c.y) * k;
    };
    l.wait.forEach((c, i) => { go(c, slot(l, i, queueX)); });
    l.busy.forEach((c, i) => { c.out = false; go(c, slot(l, i, front)); });
    for (const c of l.wait) if (!c.out) { g.globalAlpha = c.in; cart(g, c.x, c.y, l.cell, c.id, false); g.globalAlpha = 1; }
    for (const c of l.busy) cart(g, c.x, c.y, l.cell, c.id, false);
    g.fillStyle = "#17130d"; g.fillRect(tillX, 28, l.w - tillX, l.h - 36);
    g.fillStyle = l.flash > 0 ? "#ff4a3d" : "#7c1113"; g.fillRect(tillX, 28, 6, l.h - 36);
    for (const c of l.wait) if (c.out) cart(g, c.x, c.y, l.cell, c.id, true);
    l.flash -= dt;
  }
  function tick(l, dt) {
    l.t += dt;
    while (l.t >= l.trip) {
      l.t -= l.trip; l.done += l.busy.length; l.flash = Math.min(0.12, l.trip / 2);
      l.busy.forEach((c) => (c.out = true));
      l.wait.push(...l.busy);
      l.busy = l.wait.splice(0, l.size);
    }
  }
  function frame(now) {
    const dt = Math.min(0.05, (now - last) / 1000 || 0); last = now;
    for (const l of lanes) { if (playing) tick(l, dt); draw(l, playing ? dt : 0); }
    if (playing) requestAnimationFrame(frame);
  }
  const start = () => { last = performance.now(); requestAnimationFrame(frame); };
  function set() {
    step = +$("writers").value;
    const n = N[step], p = M.plain[step], q = M.group[step], win = q[0] > p[0];
    $("wOut").textContent = n; $("writers").setAttribute("aria-valuetext", `${n} writers`);
    const by = (win ? q[0] / p[0] : p[0] / q[0]).toFixed(1);
    $("verdict").textContent = win
      ? `With ${n} writers, group commit is ${by}x faster.`
      : `With ${n === 1 ? "1 writer" : n + " writers"}, plain is ${by}x faster. The crowd is too small for sharing to pay off.`;
    for (const l of lanes) {
      const m = M[l.mode][step];
      l.el.querySelector("[data-k=rate]").textContent = fmt(m[0]);
      l.el.querySelector("[data-k=p99]").textContent = m[1];
      l.el.querySelector("[data-k=trip]").textContent = m[2] === 31.5 ? "about 32" : m[2];
      l.el.classList.toggle("win", (l.mode === "group") === win);
      reset(l);
    }
    if (!playing) start();
  }
  const label = () => ($("pause").textContent = playing ? "Pause" : "Play");
  $("writers").addEventListener("input", set);
  $("pause").addEventListener("click", () => { playing = !playing; label(); if (playing) start(); });
  addEventListener("resize", () => { if (!playing) start(); });
  label(); set(); if (playing) start();
  document.fonts?.ready.then(() => { if (!playing) start(); });
}

/* The crash. Same order of steps as compactor.py: nothing a reader can see
   changes until the publish step. */
{
  const ROWS = 7, PER = 6, STEP = 1500;
  let firstSeq = 1, version = 0, crashes = 0, step = -1, mode = "ready", timer, orphans = 0;
  let shelf = [], dock = [];
  const dockSpot = document.querySelector("#dock .spot"), workSpot = document.querySelector("#work .spot"), shopSpot = document.querySelector("#shop .spot");
  const batch = (seq, copy) => `<div class="box ${copy ? "copy" : ""}"><small>batch</small>#${seq}</div>`;
  const big = (rows, a, b) => `<div class="box big">batches ${a} to ${b}<br>${rows} rows</div>`;
  const load = () => { dock = Array.from({ length: PER }, (_, i) => firstSeq + i); };
  const why = {
    ready: "Six batches are waiting. Readers can't see them yet, but they are already committed.",
    run: ["It works on copies, so the originals stay on the dock.", "The copies become one larger file. Readers still see nothing new.", "The new file is uploaded, but no version points to it yet.", "One transaction puts the file on the shelf and clears the dock. It either happens completely or not at all."],
    dead: ["Only copies were lost. All six batches are still on the dock.", "The half-made file is gone, and the batches are still on the dock.", "The uploaded file is a leftover that nothing points to. The batches are still on the dock.", ""],
    done: "Every row is on the shelf exactly once. A crash now has nothing left to redo.",
  };
  const label = { ready: "Start", run: "Kill it", dead: "Restart", done: "Send 6 more" };

  function render() {
    dockSpot.innerHTML = dock.map((s) => batch(s)).join("");
    shopSpot.innerHTML = shelf.map((f) => big(PER * ROWS, f[0], f[1])).join("") || `<div class="box big ghost">empty</div>`;
    const a = firstSeq, b = firstSeq + PER - 1;
    if (mode === "run") workSpot.innerHTML = step === 0 ? dock.map((s) => batch(s, true)).join("") : step < 3 ? big(PER * ROWS, a, b) : "";
    else if (mode !== "dead") workSpot.innerHTML = "";
    $("work").classList.toggle("dead", mode === "dead");
    $("stepText").textContent = mode === "run" ? ["Copying the batches", "Merging them into one file", "Uploading the file", "Publishing a new version"][step] : mode === "dead" ? "Killed" : mode === "done" ? `Published version ${version}` : "Not running";
    [...$("steps").children].forEach((li, i) => (li.className = mode === "done" ? "done" : step > i ? "done" : step === i ? (mode === "dead" ? "dead" : "on") : ""));
    $("killText").textContent = label[mode];
    $("kill").classList.toggle("hot", mode === "run");
    $("kill").setAttribute("aria-label", label[mode] + (mode === "done" ? " batches" : mode === "run" ? ": the compactor" : " the compactor"));
    const committed = (firstSeq + PER - 1) * ROWS, visible = shelf.length * PER * ROWS;
    $("nCommitted").textContent = committed; $("nVisible").textContent = visible;
    $("nLost").textContent = committed - visible - dock.length * ROWS;
    $("nCrash").textContent = crashes;
    $("why").textContent = mode === "run" ? why.run[step] : mode === "dead" ? why.dead[step] : why[mode];
  }
  function next() {
    step++;
    if (step === 3) {               // publish: one transaction, both effects at once
      version++; shelf.push([firstSeq, firstSeq + PER - 1]); dock = [];
      timer = setTimeout(() => { mode = "done"; render(); }, STEP);
    } else timer = setTimeout(next, STEP);
    render();
  }
  $("kill").addEventListener("click", () => {
    if (mode === "run") {
      clearTimeout(timer); crashes++;
      if (step === 3) { mode = "done"; render(); $("why").textContent = "Too late to matter: the version was already published, so nothing was left to redo."; return; }
      mode = "dead";
      if (step < 2) for (const b of workSpot.children) b.classList.add("poof");
      else workSpot.innerHTML = `<div class="box big ghost">leftover file<br>not visible</div>`;
      render();
    } else if (mode === "done") {
      if (shelf.length >= 3) { shelf = []; version = 0; firstSeq = 1; } else firstSeq += PER;
      load(); step = -1; mode = "ready"; render();
    } else { step = -1; mode = "run"; next(); }
  });
  load(); render();
}

/* The outage. Three nodes, each with its own list of writes. The leader takes
   a write first, the others copy it, and it counts as confirmed once two have
   it. When the leader goes, the running node with the longest list takes over,
   which is why it always has every confirmed write. */
{
  const TICK = 300, WRITE = 3, PICK = 10, SLOTS = 8;       // WRITE and PICK are in ticks
  const nodes = [1, 2, 3].map((n) => ({ n, on: true, has: 0 }));   // has: writes 1..has are on its disk
  let leader = nodes[0], confirmed = 0, tick = 0, picking = 0, outages = 0, refused = false;
  let playing = !calm, seen = false, timer, said = "";
  const up = () => nodes.filter((x) => x.on);

  $("nodes").innerHTML = nodes.map(({ n }) => `<div class="zone node" id="node${n}"><header><h3>Node ${n}</h3><b>Leader</b></header><p class="state"></p><ol>${"<li></li>".repeat(SLOTS)}</ol><button class="btn"></button></div>`).join("");
  for (const x of nodes) {
    x.el = $("node" + x.n);
    x.shown = 0;
    x.el.querySelector("button").addEventListener("click", () => flip(x));
  }

  function confirm() {
    const second = up().map((x) => x.has).sort((a, b) => b - a)[1];
    confirmed = Math.max(confirmed, second);
  }
  function step() {
    tick++;
    if (up().length < 2) return;
    if (picking) {
      if (--picking) return;
      leader = up().reduce((a, b) => (b.has > a.has ? b : a));
      said = `Node ${leader.n} took over. It already had every confirmed write, so nothing was lost, and writes carry on.`;
    }
    const followers = up().filter((x) => x !== leader);
    followers.forEach((x, i) => {
      const behind = leader.has - x.has;
      if (behind > 1) x.has += Math.min(behind, 2);          // catching up
      else if (behind && (tick + i) % 2) x.has++;
    });
    if (tick % WRITE === 0 && leader.has === confirmed) leader.has++;
    confirm();
  }
  function flip(x) {
    x.on = !x.on;
    const n = up().length;
    if (!x.on) {
      if (n === 2) {
        outages++;
        if (x === leader) { picking = PICK; said = `Node ${x.n} was in charge of this table. Writes wait while the other two choose a new leader.`; }
        else said = `Node ${x.n} is off, but the other two are still a majority. Writes carry on.`;
      } else said = "One node can't be sure it has the latest writes, so nothing new is confirmed. Writers get an error instead of a false promise. Switch a node back on.";
      if (n === 0) said = "Everything is off. Confirmed writes are still on the disks. Switch two nodes back on.";
    } else if (n === 1) said = "One node is back, but it takes two to confirm a write.";
    else if (n === 2) { picking = PICK; said = "Two nodes are a majority again. They choose a leader, and then writes continue."; }
    else said = `Node ${x.n} is back. It copies the writes it missed from the leader.`;
    if (!playing) toggle();
    render();
  }

  function render() {
    const n = up().length, top = Math.max(...nodes.map((x) => x.has)), first = Math.max(1, top - SLOTS + 1);
    for (const x of nodes) {
      const lead = x === leader && x.on && !picking && n > 1, behind = top - x.has;
      x.el.classList.toggle("off", !x.on);
      x.el.querySelector("b").hidden = !lead;
      x.el.querySelector(".state").textContent = !x.on ? (behind > 1 ? `Off, ${behind} writes behind` : "Off") : n < 2 ? "Waiting for another node" : picking ? "Choosing a leader" : behind > 1 ? `Catching up, ${behind} to go` : "Running";
      [...x.el.querySelectorAll("li")].forEach((li, i) => {
        const w = first + i, have = w <= x.has;
        li.textContent = have ? w : "";
        li.className = !have ? "none" : (w > confirmed ? "wait" : "") + (w > x.shown ? " new" : "");
      });
      x.shown = x.has;
      const b = x.el.querySelector("button");
      b.textContent = `Switch node ${x.n} ${x.on ? "off" : "on"}`;
    }
    $("oConfirmed").textContent = fmt(confirmed);
    $("oLost").textContent = Math.max(0, confirmed - top);
    $("oUp").textContent = n;
    $("oOut").textContent = outages;
    $("feedText").textContent = !playing ? "Writes paused" : n < 2 ? "Writes refused" : picking ? "Writes waiting" : "Writes arriving";
    $("feedPause").textContent = playing ? "Pause" : "Play";
    if ($("oWhy").textContent !== said) $("oWhy").textContent = said;
  }
  function run() {
    clearInterval(timer);
    if (playing && seen) timer = setInterval(() => { step(); render(); }, TICK);
  }
  function toggle() { playing = !playing; run(); render(); }
  $("feedPause").addEventListener("click", toggle);
  new IntersectionObserver(([e]) => { seen = e.isIntersecting; run(); }).observe($("nodes"));

  for (const x of nodes) x.has = x.shown = 6;
  confirmed = 6;
  said = "All three nodes have the same writes. A dashed box is a write that only one node has so far, so it isn't confirmed yet.";
  render();
}

/* SQL. The first receipt is a saved result of the same engine, so the page
   has something to show before anything is downloaded. */
{
  const COLS = ["ts", "sym", "trade_id", "px", "qty", "side"];
  const VERSIONS = [
    "One file with the first 12,000 trades.",
    "A second file was added: 24,000 trades.",
    "A third file was added: 36,000 trades.",
    "The three files were merged into one. Same 36,000 trades, and versions 1 to 3 still work.",
  ];
  const ENGINE = 7639897;
  let version = 4, worker, id = 0, ready = false;
  const kb = (n) => `${fmt(n / 1000)} KB`;

  function show(r, animate) {
    const numeric = r.header.map((_, i) => r.rows.length > 0 && r.rows.every((x) => x[i] == null || (x[i] !== "" && !isNaN(x[i]))));
    const cell = (v, i) => (v == null ? "NULL" : numeric[i] && !/id$/.test(r.header[i]) ? Number(v).toLocaleString("en-US", { maximumFractionDigits: 4 }) : v);
    $("out").innerHTML = `<thead><tr>${r.header.map((h, i) => `<th${numeric[i] ? ' class="num"' : ""}>${esc(h)}</th>`).join("")}</tr></thead><tbody>${r.rows.slice(0, 50).map((x) => `<tr>${x.map((v, i) => `<td${numeric[i] ? ' class="num"' : ""}>${esc(cell(v, i))}</td>`).join("")}</tr>`).join("")}</tbody>`;
    const pct = r.bytesTotal ? Math.round((100 * r.bytesRead) / r.bytesTotal) : 0;
    const el = $("receipt");
    el.innerHTML = `<h3>trades, version ${r.version}</h3><hr>${r.files.map((f) => `<p><span>${esc(f)}</span></p>`).join("")}<hr>${COLS.map((c) => (r.cols.includes(c) ? `<p><span>${c}</span><span>read</span></p>` : `<p class="skip"><span>${c}</span><span>skipped</span></p>`)).join("")}<hr><p><span>Rows in table</span><span>${fmt(r.scanned)}</span></p><p><span>Column data</span><span>${kb(r.bytesTotal)}</span></p><p><span>Used</span><span>${kb(r.bytesRead)}</span></p><strong>${pct}%</strong>${r.cols.length ? "of the data was needed" : "of the column data was needed. Each file's footer already stores its row count."}`;
    el.classList.remove("new"); if (animate) { void el.offsetWidth; el.classList.add("new"); }
  }
  function mark() {
    [...$("vers").children].forEach((b, i) => b.setAttribute("aria-pressed", i + 1 === version));
    [...$("presets").children].forEach((b, i) => b.setAttribute("aria-pressed", RECORDED[i].sql === $("query").value));
    $("verNote").textContent = VERSIONS[version - 1];
  }
  function finish(text) { $("run").disabled = false; $("status").textContent = text; }

  function offline() {
    worker?.terminate(); worker = null; ready = false;
    const saved = RECORDED.find((r) => r.sql === $("query").value.trim());
    if (saved && version === 4) { show({ ...saved.result, version: 4 }, true); finish("Couldn't load the engine, so this is a saved result."); }
    else finish("Couldn't load the database engine. The sample queries on version 4 still show saved results.");
  }
  // Download a file for the worker, showing progress for the engine.
  async function send(path) {
    let buf = null;
    try {
      const res = await fetch(path);
      if (!res.ok) throw new Error(res.status);
      const reader = res.body.getReader(), parts = [];
      for (let got = 0, r; !(r = await reader.read()).done; ) {
        parts.push(r.value); got += r.value.length;
        if (path.startsWith("engine/")) $("status").textContent = got < ENGINE ? `Loading the engine, ${Math.floor((100 * got) / ENGINE)}%` : "Starting the engine";
      }
      buf = await new Blob(parts).arrayBuffer();
    } catch { /* the worker reports it */ }
    worker?.postMessage({ type: "file", path, buf }, buf ? [buf] : []);
  }
  function run() {
    $("run").disabled = true;
    $("status").textContent = ready ? "Running" : "Loading the engine";
    if (!worker) {
      try { worker = new Worker("engine/worker.js"); } catch { return offline(); }
      worker.onerror = offline;
      worker.onmessage = ({ data }) => {
        if (data.type === "fetch") return send(data.path);
        if (data.type === "boot-error") return offline();
        ready = true;
        if (data.id !== id) return;
        if (data.type === "error") return finish(data.message);
        show({ ...data.result, version: data.version }, true);
        const n = data.result.total;
        finish(`${fmt(n)} ${n === 1 ? "row" : "rows"} in ${Math.max(1, Math.round(data.result.ms))} ms${n > 50 ? ", showing 50" : ""}`);
      };
    }
    worker.postMessage({ id: ++id, sql: $("query").value, version });
  }
  $("presets").innerHTML = RECORDED.map((r) => `<button type="button">${esc(r.name)}</button>`).join("");
  $("vers").innerHTML = VERSIONS.map((_, i) => `<button type="button" aria-label="Version ${i + 1}">${i + 1}</button>`).join("");
  $("presets").addEventListener("click", (e) => { const i = [...$("presets").children].indexOf(e.target); if (i < 0 || $("run").disabled) return; $("query").value = RECORDED[i].sql; mark(); run(); });
  $("vers").addEventListener("click", (e) => { const i = [...$("vers").children].indexOf(e.target); if (i < 0 || $("run").disabled) return; version = i + 1; mark(); run(); });
  $("query").addEventListener("input", mark);
  $("query").addEventListener("keydown", (e) => { if (e.key === "Enter" && (e.metaKey || e.ctrlKey) && !$("run").disabled) { e.preventDefault(); run(); } });
  $("run").addEventListener("click", run);
  $("query").value = RECORDED[0].sql; mark(); show({ ...RECORDED[0].result, version: 4 }, false);
}

/* Measured rates as [name, before, now]. The first row is the longest bar. */
{
  const bars = (id, rows, top) => ($(id).innerHTML = rows.map(([n, a, b], i) => `<div><h3>${n}</h3><div class="bar${top && !i ? " top" : ""}"><i style="width:${(b / rows[0][2]) * 100}%"></i><span>${fmt(b)}/s</span></div><div class="bar old"><i style="width:${(a / rows[0][2]) * 100}%"></i><span>was ${fmt(a)}</span></div></div>`).join(""));
  bars("bars", [["One table, group commit", 4983, 6454], ["One table, plain", 1940, 3161], ["100 tables, plain", 811, 1443], ["100 tables, group commit", 730, 1169]], true);
  bars("smallBars", [["10 rows (1.6 KB), 64 writers", 146, 291], ["10 rows (1.6 KB), 1 writer", 58, 94], ["800 rows (22 KB), 64 writers", 85, 110], ["800 rows (22 KB), 1 writer", 46, 62]]);
  // Database cores needed for 100 tables: 7.2 measured, the rest scaled from it at 5 ms per commit.
  const need = [[7.2, 1443, "", "100 tables today"], [15.8, 3161, "About ", "to match one table, plain"], [32, 6454, "About ", "to match one table, group commit"]];
  $("cores").innerHTML = need.map(([c, rate, about, what], i) => `<div${i ? "" : ' class="real"'}><b>${about}${i ? Math.round(c) : c} cores</b><span aria-hidden="true">${"<i></i>".repeat(Math.ceil(c))}</span><p>${fmt(rate)}/s, ${what}</p></div>`).join("");
}
