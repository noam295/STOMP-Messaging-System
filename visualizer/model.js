/* Pure reconstruction shared by Live and Replay. Missing records never become success. */
(function(root) {
  "use strict";
  function build(events) {
    const state = {
      clients: new Map(), channels: new Map(), commands: new Map(), deliveries: new Map(), tasks: new Map(), dropped: 0, stopped: null
    };
    const client = id => {
      if (!state.clients.has(id)) state.clients.set(id, {
        id, username: null, open: null, subscriptions: new Map()
      });
      return state.clients.get(id);
    };
    for (const e of events) {
      const d = e.details || {}, id = e.connectionId;
      if (e.type === "connection.opened") client(id).open = true;
      if (e.type === "auth.succeeded") client(id).username = e.username || d.username;
      if (e.type === "connection.closed") {
        client(id).open = false;
        client(id).subscriptions.clear();
      }
      if (e.type === "subscription.added") client(id).subscriptions.set(d.channel, d.subscriptionId);
      if (e.type === "subscription.removed") client(id).subscriptions.delete(d.channel);
      if (e.type === "stomp.command_decoded") state.commands.set(e.commandId, e);
      if (e.deliveryId) {
        if (!state.deliveries.has(e.deliveryId)) state.deliveries.set(e.deliveryId, {
          id: e.deliveryId, connectionId: id, commandId: e.commandId, events: []
        });
        const delivery = state.deliveries.get(e.deliveryId);
        delivery.events.push(e);
        if (e.type === "delivery.queued") delivery.queued = e;
        if (e.type === "delivery.socket_write_completed") delivery.completed = e;
        if (e.type === "delivery.rejected") delivery.rejected = e;
      }
      if (e.taskId && e.type.startsWith("task.")) {
        if (!state.tasks.has(e.taskId)) state.tasks.set(e.taskId, {
          id: e.taskId, events: [], connectionId: id
        });
        const task = state.tasks.get(e.taskId);
        task.events.push(e);
        if (e.type === "task.queued") task.queued = e;
        if (e.type === "task.started") task.started = e;
        if (e.type === "task.finished") task.finished = e;
      }
      if (e.type === "trace.dropped") state.dropped = Math.max(state.dropped, Number(d.total) || 0);
      if (e.type === "trace.capture_stopped") {
        state.stopped = e;
        state.dropped = Math.max(state.dropped, Number(d.droppedTotal) || 0);
      }
    }
    for (const c of state.clients.values()) for (const [channel, subscriptionId] of c.subscriptions) {
      if (c.open === false) continue;
      if (!state.channels.has(channel)) state.channels.set(channel, []);
      state.channels.get(channel).push({
        connectionId: c.id, subscriptionId
      });
    }
    return state;
  }
  function journey(events, commandId) {
    const command = events.find(e => e.commandId === commandId && e.type === "stomp.command_decoded");
    if (!command) return null;
    return {
      command, read: command.readTaskId ? events.find(e => e.readTaskId === command.readTaskId && e.type === "socket.read_completed") : null,
      task: command.taskId ? events.find(e => e.taskId === command.taskId && e.type === "task.started") : null,
      route: events.find(e => e.commandId === commandId && e.type === "message.routed"),
      events: events.filter(e => e.commandId === commandId)
    };
  }
  root.TraceModel = {
    build, journey
  };
})(typeof window !== "undefined" ? window : globalThis);
