/* No application control endpoints. All UI state comes from recorded events. */
"use strict";
const $ = id => document.getElementById(id);
let events = [], position = 0, run = null, metadata = null, mode = "live", paused = false, stream = null, playing = false, playTimer = null;
let selectedCommand = null, selectedEvent = null, warnings = [], partial = false, generation = 0, renderQueued = false;
let state = TraceModel.build([]);
const names = {
  overview: ["System overview", "Follow actual connections, subscriptions, and message delivery."], journey: ["Message journey", "Inspect one decoded command through routing and socket writes."], workers: ["Worker timeline", "See when real threads execute work, and where tasks wait."], log: ["Event log", "Explore the recorded facts behind every view."]
};
const text = (tag, value, className) => {
  const n = document.createElement(tag);
  n.textContent = value;
  if (className) n.className = className;
  return n;
};
const channel = e => e.channel || (e.details || {}).channel || "";
const user = id => {
  const c = state.clients.get(id);
  return c && c.username ? c.username : `connection ${id}`;
};
const seconds = ns => (Number(ns || 0) / 1e9).toFixed(3) + "s";
function showView(view) {
  for (const [id, title] of Object.entries(names)) $(id).classList.toggle("hidden", id !== view);
  document.querySelectorAll("nav button").forEach(n => n.classList.toggle("active", n.dataset.view === view));
  $("view-title").textContent = names[view][0];
  $("view-subtitle").textContent = names[view][1];
}
function optionValues(id, values, label) {
  const select = $(id), previous = select.value;
  select.replaceChildren(new Option(label, ""));
  for (const [value, title] of values) select.add(new Option(title, value));
  select.value = previous;
}
function matches(e) {
  const client = $("filter-client").value, topic = $("filter-channel").value, thread = $("filter-thread").value, command = $("filter-command").value;
  const related = e.commandId ? [state.commands.get(e.commandId)].filter(Boolean) :
    [...state.commands.values()].filter(c => (e.taskId && c.taskId === e.taskId) || (e.readTaskId && c.readTaskId === e.readTaskId));
  return (!client || String(e.connectionId) === client || String(e.sourceConnectionId) === client) &&
    (!topic || channel(e) === topic || related.some(c => channel(c) === topic)) &&
    (!thread || e.thread === thread) && (!command || related.some(c => c.details.command === command));
}
function requestRender() {
  if (renderQueued) return;
  renderQueued = true;
  requestAnimationFrame(() => {
    renderQueued = false;
    render();
  });
}
function render() {
  const prefix = events.slice(0, position);
  state = TraceModel.build(prefix);
  $("count-clients").textContent = [...state.clients.values()].filter(c => c.open === true).length;
  $("count-channels").textContent = state.channels.size;
  $("count-commands").textContent = state.commands.size;
  $("count-deliveries").textContent = [...state.deliveries.values()].filter(d => d.completed).length;
  optionValues("filter-client", [...state.clients.values()].map(c => [String(c.id), `${c.username || "Unauthenticated"} · #${c.id}`]), "All clients");
  optionValues("filter-channel", [...new Set(prefix.map(channel).filter(Boolean))].sort().map(c => [c, c]), "All channels");
  optionValues("filter-thread", [...new Set(prefix.map(e => e.thread))].sort().map(t => [t, t]), "All threads");
  optionValues("filter-type", [...new Set(prefix.map(e => e.type))].sort().map(t => [t, t]), "All event types");
  $("mode-badge").textContent = metadata ? metadata.mode.toUpperCase() : "—";
  $("run-label").textContent = run ? run.replace("stomp-trace-", "").slice(0, 8) : "";
  $("playback").classList.toggle("hidden", mode !== "replay");
  $("pause-live").classList.toggle("hidden", mode !== "live");
  $("live-mode").classList.toggle("selected", mode === "live");
  $("replay-mode").classList.toggle("selected", mode === "replay");
  $("seek").max = events.length;
  $("seek").value = position;
  $("position").textContent = `${position} / ${events.length}`;
  $("previous").disabled = position === 0;
  $("next").disabled = position === events.length;
  const health = [];
  const knownDrops = Math.max(state.dropped, Number(metadata && metadata.droppedTotal) || 0);
  if (knownDrops) health.push(`${knownDrops} trace events dropped in this run. Derived state and journeys may be incomplete.`);
  if (warnings.length) health.push(`${warnings.length} malformed/unsupported records skipped.`);
  if (partial) health.push("Final JSONL line is incomplete; awaiting bytes or interrupted capture.");
  if (state.stopped && state.stopped.details.unwrittenEvents) health.push(`${state.stopped.details.unwrittenEvents} queued records were not written.`);
  if (metadata && metadata.captureStatus === "unknown") health.push("Capture end not observed: the server may be running, idle, or interrupted. Lifecycle status is unknown.");
  if (metadata && metadata.stopReason === "size_limit") health.push("Trace size limit reached. STOMP may continue; subsequent activity is not captured.");
  if (state.stopped && [...state.clients.values()].some(client => client.open === true)) {
    health.push("Capture ended with connections lacking closure records. Their current connection state is unknown.");
  }
  $("health").textContent = health.join(" ");
  $("health").classList.toggle("hidden", !health.length);
  renderTopology();
  renderCommands(prefix);
  renderJourney(prefix);
  renderTimeline(prefix);
  renderLog(prefix);
  const reactor = metadata && metadata.mode === "reactor";
  $("architecture-title").textContent = metadata ? (reactor ? "Reactor: I/O and protocol work execute on different threads" : "TPC: a dedicated connection thread reads and processes") : "Select a run to inspect its architecture";
  $("architecture-note").textContent = metadata ? (reactor ? "The Selector performs socket reads and writes. Actor tasks preserve FIFO per connection while different connections share workers. A connection is not permanently assigned to a worker." : "Underlying reads refill a buffered stream on the connection thread. Protocol processing runs on that thread; publication writes synchronously from the sending thread, including writes to other clients.") : "Start Java with tracing enabled, then refresh the run list. Previously recorded runs remain available without Java.";
  const flow = reactor ? ["Selector read", "Actor FIFO", "Worker decoding + protocol", "Outgoing buffer", "Selector write"] : ["Underlying read", "Connection-thread decoding", "Protocol + routing", "Synchronous write / flush"];
  $("architecture-flow").replaceChildren();
  if (metadata) flow.forEach((s, i) => {
    if (i) $("architecture-flow").append(text("b", "→"));
    $("architecture-flow").append(text("span", s));
  });
}
function renderTopology() {
  const target = $("topology");
  target.replaceChildren();
  const clients = [...state.clients.values()].filter(c => c.open !== false && (!$("filter-client").value || String(c.id) === $("filter-client").value));
  const channels = [...state.channels.keys()].filter(c => !$("filter-channel").value || c === $("filter-channel").value);
  if (!clients.length) {
    target.append(text("div", "No observed connections at this position.", "empty"));
    return;
  }
  const ns = "http://www.w3.org/2000/svg", svg = document.createElementNS(ns, "svg");
  svg.classList.add("topology");
  const height = Math.max(295, 70 + Math.max(clients.length, channels.length) * 65);
  svg.setAttribute("viewBox", `0 0 620 ${height}`);
  svg.style.height = height + "px";
  const add = (tag, attrs, value) => {
    const n = document.createElementNS(ns, tag);
    for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
    if (value !== undefined) n.textContent = value;
    svg.append(n);
    return n;
  };
  clients.forEach((c, i) => {
    for (const name of c.subscriptions.keys()) {
      const j = channels.indexOf(name);
      if (j >= 0) add("path", {
        d: `M 210 ${60 + i * 65} C 310 ${60 + i * 65},310 ${60 + j * 65},410 ${60 + j * 65}`, class: "edge"
      });
    }
  });
  clients.forEach((c, i) => {
    const g = add("g", {
      class: "svg-node", tabindex: "0", role: "button", "aria-label": `Inspect ${user(c.id)}`
    });
    const rect = document.createElementNS(ns, "rect");
    for (const [k, v] of Object.entries({
      x: 25, y: 35 + i * 65, width: 185, height: 48, rx: 8, class: "node-box"
    })) rect.setAttribute(k, v);
    g.append(rect);
    for (const [t, y, cl] of [[c.username || "Unauthenticated", 55, "node-text"], [`connection #${c.id}`, 72, "node-subtext"]]) {
      const n = document.createElementNS(ns, "text");
      n.setAttribute("x", 40);
      n.setAttribute("y", y + i * 65);
      n.setAttribute("class", cl);
      n.textContent = t;
      g.append(n);
    }
    const inspect = () => {
      $("filter-client").value = c.id;
      showView("log");
      requestRender();
    };
    g.onclick = inspect;
    g.onkeydown = e => {
      if (e.key === "Enter") inspect();
    };
  });
  channels.forEach((name, i) => {
    const g = add("g", {
      class: "svg-node", tabindex: "0", role: "button", "aria-label": `Inspect ${name}`
    });
    const rect = document.createElementNS(ns, "rect");
    for (const [k, v] of Object.entries({
      x: 410, y: 35 + i * 65, width: 185, height: 48, rx: 8, class: "node-box channel-box"
    })) rect.setAttribute(k, v);
    g.append(rect);
    for (const [t, y, cl] of [[name, 55, "node-text channel-text"], [`${state.channels.get(name).length} subscriptions`, 72, "node-subtext"]]) {
      const n = document.createElementNS(ns, "text");
      n.setAttribute("x", 425);
      n.setAttribute("y", y + i * 65);
      n.setAttribute("class", cl);
      n.textContent = t;
      g.append(n);
    }
    const inspect = () => {
      $("filter-channel").value = name;
      showView("log");
      requestRender();
    };
    g.onclick = inspect;
    g.onkeydown = e => {
      if (e.key === "Enter") inspect();
    };
  });
  target.append(svg);
}
function renderCommands(prefix) {
  const list = [...state.commands.values()].filter(matches);
  $("recent-commands").replaceChildren();
  for (const e of list.slice(-5).reverse()) {
    const button = text("button", "", "command-row");
    button.append(text("span", "↳", "command-icon"));
    const main = text("span", "", "command-main");
    main.append(text("strong", e.details.command), text("small", `${user(e.connectionId)} · ${channel(e) || "connection command"}`));
    button.append(main, text("span", seconds(e.monotonicNs), "command-time"));
    button.onclick = () => {
      selectedCommand = e.commandId;
      showView("journey");
      requestRender();
    };
    $("recent-commands").append(button);
  }
  if (!list.length) $("recent-commands").append(text("div", "Decoded commands will appear here.", "empty"));
  optionValues("command-select", list.map(e => [e.commandId, `${e.details.command} · ${user(e.connectionId)} · ${channel(e) || "—"} · ${e.commandId}`]), "Select a decoded command");
  if (selectedCommand && state.commands.has(selectedCommand)) $("command-select").value = selectedCommand;
}
function renderJourney(prefix) {
  const target = $("journey-content");
  target.replaceChildren();
  const j = TraceModel.journey(prefix, selectedCommand);
  if (!j) {
    target.append(text("div", "Select a decoded command from Recent commands, the event log, or the list above.", "empty"));
    return;
  }
  const summary = text("div", "", "journey-summary");
  for (const value of [j.command.details.command, user(j.command.connectionId), channel(j.command) || "connection command", j.command.commandId]) summary.append(text("span", value, "badge"));
  target.append(summary);
  const stage = (title, lines, status = "done") => {
    const n = text("div", "", `stage ${status}`);
    n.append(text("h3", title));
    for (const line of lines) n.append(text("p", line));
    target.append(n);
    return n;
  };
  stage("1 / Actual socket read", j.read ? [`${j.read.details.bytes} bytes · ${j.read.thread} · ${j.read.readTaskId}`, "This is the read during which decoding completed. Earlier reads may also have contributed bytes."] : ["Read link unavailable in the recorded trace."], j.read ? "done" : "unknown");
  const task = j.task && state.tasks.get(j.task.taskId);
  stage("2 / Processing", j.task ? [`${j.task.thread} · ${j.task.taskId}`, task && task.queued ? `Queued on ${task.queued.thread}; executed by ${j.task.thread}.` : "TPC connection-thread processing; no ActorThreadPool queue.", task && task.finished ? "Task completion recorded." : "Task completion not yet observed."] : ["Task link unavailable."], task && task.finished ? "done" : "unknown");
  stage("3 / STOMP command decoded", [`${j.command.details.command} · ${j.command.commandId} · ${seconds(j.command.monotonicNs)}`, j.command.details.validStructure ? "Complete frame decoded; command validation follows." : "Complete frame decoded with invalid structure."], j.command.details.validStructure ? "done" : "failed");
  if (j.route) {
    const recipients = j.route.details.recipients || [];
    const routing = stage("4 / Routing snapshot", [`${channel(j.route)} · ${recipients.length} selected recipient(s)`, "Selection is recorded at publication time; later membership changes do not rewrite it."]);
    const cards = text("div", "", "recipients");
    for (const recipient of recipients) {
      const n = text("div", "", "recipient");
      n.append(text("strong", `${user(recipient.connectionId)} · #${recipient.connectionId}`), text("p", `subscription:${recipient.subscriptionId}`));
      const d = [...state.deliveries.values()].find(d => d.commandId === selectedCommand && d.connectionId === recipient.connectionId);
      n.append(text("p", d ? d.id : "Delivery event not observed"));
      const label = d && d.completed ? "Complete socket write observed" : d && d.rejected ? "Delivery rejected" : "Pending / unknown";
      n.append(text("p", label, d && d.completed ? "done-text" : d && d.rejected ? "error-text" : "warn-text"));
      if (d && d.queued) n.append(text("p", d.queued.details.path === "synchronous" ? "Accepted for synchronous write" : "Accepted into outgoing queue"));
      cards.append(n);
    }
    routing.append(cards);
  }
  else if (j.command.details.command === "SEND") stage("4 / Routing snapshot", ["No routing decision recorded. Validation may have failed, processing may be pending, or trace data may be missing."], "unknown");
  const related = [...state.deliveries.values()].filter(d => d.commandId === selectedCommand);
  if (!j.route && related.length) for (const d of related) stage("4 / Response delivery", [`${user(d.connectionId)} · ${d.id}`, d.completed ? "Complete socket write observed." : d.rejected ? "Delivery rejected." : "Completion not observed."], d.completed ? "done" : d.rejected ? "failed" : "unknown");
  const error = j.events.find(e => e.type === "stomp.error");
  if (error) stage("Protocol ERROR", [error.details.reason], "failed");
  stage("Observation boundary", ["Socket write completion is server-side evidence. Destination client processing is not observable here."], "unknown");
}
function renderTimeline(prefix) {
  const target = $("timeline");
  target.replaceChildren();
  const tasks = [...state.tasks.values()].filter(t => (t.started || t.queued) && matches(t.started || t.queued));
  if (!tasks.length) {
    target.append(text("div", "No task execution recorded at this position.", "empty"));
    return;
  }
  const min = tasks.reduce((n, t) => Math.min(n, Number((t.queued || t.started).monotonicNs)), Infinity);
  const max = Math.max(min + 1e6, prefix.reduce((n, e) => Math.max(n, Number(e.monotonicNs)), 0)), span = max - min;
  const scale = text("div", "", "timeline-scale");
  scale.append(text("span", seconds(min)), text("span", seconds(max)));
  target.append(scale);
  const rows = new Map();
  function lane(name) {
    if (!rows.has(name)) rows.set(name, []);
    return rows.get(name);
  }
  for (const task of tasks) {
    if (task.queued) lane(`Actor queue · #${task.connectionId}`).push({
      task, start: task.queued, end: task.started, queued: true
    });
    if (task.started) lane(task.started.thread).push({
      task, start: task.started, end: task.finished, queued: false
    });
  }
  for (const [name, items] of rows) {
    const row = text("div", "", "thread-row");
    row.append(text("div", name, "thread-name"));
    const track = text("div", "", "thread-track");
    for (const item of items) {
      const {
        task, start, end, queued
      }
        = item;
      const from = Number(start.monotonicNs), to = end ? Number(end.monotonicNs) : max;
      const bar = text("button", "", `task-bar${queued ? " queue-bar" : ""}${end ? "" : " pending"}`);
      bar.style.left = ((from - min) / span * 99) + "%";
      bar.style.width = Math.max(.8, (to - from) / span * 99) + "%";
      bar.title = `${task.id} · ${user(task.connectionId)} · ${(start.details || {}).kind} · ${queued ? "waiting for execution; worker not yet assigned" : "elapsed execution, including waits"} · ${((to - from) / 1e6).toFixed(3)} ms${end ? "" : " · end not observed"}`;
      bar.append(text("span", `#${task.connectionId} ${queued ? "queued" : (start.details || {}).kind || "task"}`));
      bar.onclick = () => inspect(start);
      track.append(bar);
    }
    row.append(track);
    target.append(row);
  }
  $("timeline-note").textContent = metadata && metadata.mode === "reactor" ? "Dashed actor lanes show queue waiting; worker lanes show actual execution. Connections can move between workers. Elapsed execution includes SQL/I/O waits." : "Actual connection-thread read-processing spans. There is no ActorThreadPool queue in TPC. Elapsed time includes synchronous writes and SQL waits.";
}
function renderLog(prefix) {
  const search = $("search").value.toLowerCase(), type = $("filter-type").value;
  const filtered = prefix.filter(e => matches(e) && (!type || e.type === type) && (!search || JSON.stringify(e).toLowerCase().includes(search)));
  $("log-count").textContent = `${filtered.length} matching events · latest ${Math.min(200, filtered.length)} shown · ${prefix.length} at this position`;
  $("event-rows").replaceChildren();
  for (const e of filtered.slice(-200).reverse()) {
    const row = document.createElement("tr");
    const kind = e.type.includes("completed") || e.type === "auth.succeeded" ? "event-success" : e.type.includes("error") || e.type.startsWith("trace.") ? "event-warning" : "event-type";
    for (const [value, cl] of [[`${seconds(e.monotonicNs)} / ${e.seq}`, ""], [e.type, kind], [e.component, ""], [e.thread, ""], [e.connectionId ? `${user(e.connectionId)} #${e.connectionId}` : "—", ""], [channel(e) || "—", ""], [JSON.stringify(e.details || {}), ""]]) row.append(text("td", value, cl));
    row.onclick = () => inspect(e);
    $("event-rows").append(row);
  }
}
function inspect(e) {
  selectedEvent = e;
  $("event-json").textContent = JSON.stringify(e, null, 2);
  $("inspect-command").disabled = !e.commandId;
  $("event-dialog").showModal();
}
function disconnect() {
  if (stream) {
    stream.close();
    stream = null;
  }
}
function connect() {
  disconnect();
  if (!run || mode !== "live" || paused) return;
  const selectedRun = run;
  const after = events.length ? events[events.length - 1].seq : 0;
  stream = new EventSource(`/api/runs/${run}/stream?after=${after}`);
  stream.onopen = () => {
    $("stream-status").textContent = "● Live stream connected";
    $("stream-status").classList.add("success");
  };
  stream.onmessage = message => {
    if (run !== selectedRun) return;
    const e = JSON.parse(message.data);
    if (!events.length || e.seq > events[events.length - 1].seq) events.push(e);
    position = events.length;
    requestRender();
  };
  stream.addEventListener("status", message => {
    if (run !== selectedRun) return;
    const status = JSON.parse(message.data);
    metadata = status.run;
    warnings = status.warnings;
    partial = status.partialFinalLine;
    requestRender();
  });
  stream.addEventListener("end", () => {
    disconnect();
    $("stream-status").textContent = "Capture ended · replay available";
    requestRender();
  });
  stream.addEventListener("unavailable", () => {
    disconnect();
    $("stream-status").textContent = "Run no longer available";
  });
  stream.onerror = () => {
    $("stream-status").textContent = "Stream interrupted · reconnecting";
    $("stream-status").classList.remove("success");
  };
}
async function loadRun(id) {
  disconnect();
  stopPlay();
  const token = ++generation;
  run = id;
  events = [];
  position = 0;
  selectedCommand = null;
  metadata = null;
  warnings = [];
  partial = false;
  if (!id) {
    render();
    return;
  }
  $("stream-status").textContent = "Loading recorded events…";
  try {
    let after = 0;
    while (true) {
      const response = await fetch(`/api/runs/${id}/events?after=${after}&limit=1000`);
      if (!response.ok) throw Error("Run unavailable or invalid");
      const page = await response.json();
      if (token !== generation) return;
      events.push(...page.events);
      metadata = page.run;
      warnings = page.warnings;
      partial = page.partialFinalLine;
      if (!page.events.length || page.nextAfter >= page.lastSeq) break;
      after = page.nextAfter;
    }
    position = mode === "live" ? events.length : 0;
    render();
    if (mode === "live") connect();
    else $("stream-status").textContent = "Replay · recorded events";
  }
  catch (error) {
    $("stream-status").textContent = error.message;
  }
}
async function refreshRuns() {
  try {
    const response = await fetch("/api/runs"), data = await response.json();
    const previous = run;
    optionValues("run-select", data.runs.map(r => [r.runId, `${r.mode.toUpperCase()} · ${r.startedAt} · ${r.runId.slice(-8)}`]), "Select a recorded run");
    if (previous && data.runs.some(r => r.runId === previous)) $("run-select").value = previous;
    else if (!previous && data.runs.length) {
      $("run-select").value = data.runs[0].runId;
      await loadRun(data.runs[0].runId);
    }
  }
  catch (error) {
    $("stream-status").textContent = "Viewer unavailable";
  }
}
function stopPlay() {
  playing = false;
  clearTimeout(playTimer);
  $("play").textContent = "Play";
}
function advance() {
  if (!playing) return;
  if (position >= events.length) {
    stopPlay();
    return;
  }
  position++;
  render();
  if (position >= events.length) {
    stopPlay();
    return;
  }
  const now = events.slice(0, position).reduce((max, e) => Math.max(max, Number(e.monotonicNs)), 0), next = Number(events[position].monotonicNs);
  playTimer = setTimeout(advance, Math.max(0, (next - now) / 1e6 / Number($("speed").value)));
}
document.querySelectorAll("nav button").forEach(n => n.onclick = () => showView(n.dataset.view));
for (const id of ["filter-client", "filter-channel", "filter-thread", "filter-command", "filter-type"]) $(id).onchange = requestRender;
$("search").oninput = requestRender;
$("clear-filters").onclick = () => {
  for (const id of ["filter-client", "filter-channel", "filter-thread", "filter-command", "filter-type", "search"]) $(id).value = "";
  requestRender();
};
$("command-select").onchange = () => {
  selectedCommand = $("command-select").value;
  requestRender();
};
$("run-select").onchange = () => loadRun($("run-select").value);
$("refresh-runs").onclick = refreshRuns;
$("live-mode").onclick = () => {
  mode = "live";
  paused = false;
  $("pause-live").textContent = "Pause live";
  loadRun(run);
};
$("replay-mode").onclick = () => {
  mode = "replay";
  loadRun(run);
};
$("pause-live").onclick = () => {
  paused = !paused;
  $("pause-live").textContent = paused ? "Resume live" : "Pause live";
  if (paused) {
    disconnect();
    $("stream-status").textContent = "Presentation paused · server unaffected";
  }
  else connect();
};
$("begin").onclick = () => {
  stopPlay();
  position = 0;
  render();
};
$("previous").onclick = () => {
  stopPlay();
  position = Math.max(0, position - 1);
  render();
};
$("next").onclick = () => {
  stopPlay();
  position = Math.min(events.length, position + 1);
  render();
};
$("seek").oninput = () => {
  stopPlay();
  position = Number($("seek").value);
  render();
};
$("play").onclick = () => {
  if (playing) {
    stopPlay();
    return;
  }
  playing = true;
  $("play").textContent = "Pause";
  advance();
};
$("speed").onchange = () => {
  if (playing) {
    clearTimeout(playTimer);
    advance();
  }
};
$("close-dialog").onclick = () => $("event-dialog").close();
$("copy-json").onclick = async () => {
  try {
    await navigator.clipboard.writeText($("event-json").textContent);
    $("copy-json").textContent = "Copied";
    setTimeout(() => $("copy-json").textContent = "Copy JSON", 1000);
  }
  catch (error) {
    $("copy-json").textContent = "Select and copy the JSON above";
  }
};
$("inspect-command").onclick = () => {
  if (selectedEvent && selectedEvent.commandId) {
    selectedCommand = selectedEvent.commandId;
    $("event-dialog").close();
    showView("journey");
    requestRender();
  }
};
render();
refreshRuns();
