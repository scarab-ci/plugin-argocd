// The Argo CD step panel: where the requested image is on its way from git
// to the Pods, below a `wait-live` step on Scarab's Run page.
//
// It runs in a sandboxed frame with an opaque origin and talks to the Run
// page only by postMessage (bridge version 1):
//
//   frame → page  {type:"scarab:ready", v:1}
//                 {type:"scarab:resize", v:1, height}
//                 {type:"scarab:open-link", v:1, link, path}
//                 {type:"scarab:token-refused", v:1}
//   page → frame  {type:"scarab:context", v:1, context}
//
// The context carries the theme tokens, the step's gate state, a token
// for this frame's data route and `links`, the names of the link slots an
// org admin has bound. When `dashboard` is among them the panel shows
// "Open in Argo CD", which asks the Run page to open the Application's
// path under the address the admin set; the panel never sees that
// address.
//
// Data comes from `api/status` (relative to the page), with that token as
// `Authorization: Bearer`. While the gate is open the panel reads it every
// 5 s; once the gate's state is anything else, it reads the view the
// plugin kept. When the plugin has kept none yet (it keeps the view of a
// wait it did not answer at its next gate pass), the panel reads again
// after 5 s, 10 s, 20 s and so on, at most every 60 s. It reads and links;
// it never writes.
//
// A 401 means the token was refused: the panel posts scarab:token-refused
// (at most once per 10 s), keeps what it shows, and reads again when the
// next scarab:context brings a token.
//
// Gate states: not_reached, open, passed, failed, expired, cancelled,
// skipped. A state the panel does not know reads as over, in neutral words.
"use strict";
(function () {
  var V = 1;
  var POLL_MS = 5000;
  var REFUSED_EVERY_MS = 10000;

  var ctx = null; // the latest context
  var data = null; // the last answer that carried a view
  var problem = null; // why the last read gave no fresh view
  var notReached = false; // the gate's wait is not reached yet
  var inputsOmitted = false; // Scarab left the gate's inputs out for size
  var waitingForAccess = false; // a 401: wait for the next context
  var refusedAt = 0; // when scarab:token-refused was last posted
  var resolvedTries = 0; // reads of a resolved gate that had no view kept at resolution
  var MAX_RESOLVED_TRIES = 3;
  var keptTries = 0; // reads in a row of an ended gate that found no kept view
  var keptDelay = POLL_MS; // how long before the next of those reads
  var MAX_KEPT_DELAY_MS = 60000;
  var timer = null;
  var seq = 0;
  var root = document.getElementById("root");

  function post(msg) {
    msg.v = V;
    parent.postMessage(msg, "*");
  }

  // ------------------------------------------------------------ helpers

  function h(tag, attrs) {
    var el = document.createElement(tag);
    if (attrs) {
      for (var k in attrs) {
        if (attrs[k] == null || attrs[k] === false) continue;
        if (k === "class") el.className = attrs[k];
        else el.setAttribute(k, attrs[k]);
      }
    }
    for (var i = 2; i < arguments.length; i++) add(el, arguments[i]);
    return el;
  }

  function add(el, child) {
    if (child == null || child === false) return;
    if (Array.isArray(child)) {
      child.forEach(function (c) { add(el, c); });
      return;
    }
    el.appendChild(typeof child === "object" ? child : document.createTextNode(String(child)));
  }

  function pad(n) { return String(n).padStart(2, "0"); }

  function ms(t) {
    if (t == null) return null;
    var v = typeof t === "number" ? t : Date.parse(t);
    return isNaN(v) ? null : v;
  }

  function hms(t) {
    var v = ms(t);
    if (v == null) return "";
    var d = new Date(v);
    return d.getHours() + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds());
  }

  // A duration, "2m 08s", with a no-break space so it never splits.
  function dur(seconds) {
    var s = Math.max(0, Math.round(seconds));
    return s < 60 ? s + "s" : Math.floor(s / 60) + "m\u00a0" + pad(s % 60) + "s";
  }

  // "2m 08s ago", on one line.
  function ago(seconds) { return dur(seconds) + "\u00a0ago"; }

  // Seconds from `t` to `until` (Unix ms), or to now without one.
  function since(t, until) {
    var v = ms(t);
    return v == null ? null : ((until == null ? Date.now() : until) - v) / 1000;
  }

  function between(a, b) {
    var x = ms(a), y = ms(b);
    return x == null || y == null ? null : (y - x) / 1000;
  }

  function short(rev) { return rev ? String(rev).split(",")[0].slice(0, 7) : ""; }

  // Where the image reference's tag or digest starts.
  function cut(ref) {
    var at = ref.lastIndexOf("@");
    if (at >= 0) return at + 1;
    var colon = ref.lastIndexOf(":");
    if (colon > ref.lastIndexOf("/")) return colon + 1;
    return ref.lastIndexOf("/") + 1;
  }

  function tagOf(ref) {
    if (!ref) return "";
    var c = cut(ref), tail = ref.slice(c);
    return ref.lastIndexOf("@") >= 0 && tail.length > 19 ? tail.slice(0, 19) + "…" : tail;
  }

  // Text whose words with a "-" or "/" (image references, Pod and hook
  // names) never break at a hyphen: such a word moves to the next line
  // whole, breaks after a "/" only when it is wider than the line, and
  // inside a path segment only when that segment is.
  function words(text) {
    if (text == null || text === "") return null;
    return String(text).split(/( +)/).map(function (w) {
      if (!/[-\/]/.test(w)) return w;
      var segs = [], from = 0;
      for (var i = 0; i < w.length; i++) {
        if (w[i] === "/") { segs.push(w.slice(from, i + 1)); from = i + 1; }
      }
      if (from < w.length) segs.push(w.slice(from));
      if (segs.length === 1) return h("span", { class: "nb" }, w);
      return h("span", { class: "nb" }, segs.map(function (seg, i) { return [i ? h("wbr") : null, h("span", { class: "nb" }, seg)]; }));
    });
  }

  // An image reference: the registry and path shrink first, the tag never.
  function img(ref, kind) {
    var c = cut(ref);
    return h("span", { class: "img", title: ref },
      h("span", { class: "p" }, "‎" + ref.slice(0, c) + "‎"),
      h("span", { class: "t" + (kind ? " " + kind : "") }, tagOf(ref)));
  }

  function chip(text, old) {
    var cls = { Synced: "ok", OutOfSync: "warn", Healthy: "ok", Progressing: "run", Degraded: "danger",
      Suspended: "warn", Missing: "warn" }[text] || "old";
    return h("span", { class: "chip " + (old ? "old" : cls) }, text || "Unknown");
  }

  function gateState(c) { return c && c.step ? c.step.gate_state : null; }

  // The moment a view's durations run to. A view kept when the gate ended,
  // or the last read left on screen after it ended, stops where it was
  // read (`past`); a view of an open gate runs to now.
  function clockOf(body) {
    var at = body.kept ? ms(body.kept.taken_at) : gateState(ctx) !== "open" ? ms(body.observed_at) : null;
    return at == null ? { at: Date.now(), past: false } : { at: at, past: true };
  }

  // How long before the view's moment `t` was: "2m 08s ago" for a view of
  // now, "2m 08s before 12:04:05" for a past one.
  function before(t, clock) {
    var s = since(t, clock.at);
    if (s == null) return null;
    return clock.past ? dur(s) + " before\u00a0" + hms(clock.at) : ago(s);
  }

  // How the gate ended, after "when the gate" / "before the gate".
  function ended(state) {
    return { passed: "passed", failed: "failed", expired: "expired", cancelled: "was cancelled" }[state] || "closed";
  }

  // A line of facts joined by " · ". Each fact keeps to one line (it wraps
  // inside only when it is wider than the line) and carries the "·" after
  // it, so a line breaks between facts, never inside one, and never starts
  // with a "·".
  function facts(items) {
    items = items.filter(function (f) { return f != null && f !== ""; });
    return items.map(function (f, i) {
      return [i ? " " : null, h("span", { class: "nb" }, words(i < items.length - 1 ? f + "\u00a0·" : f))];
    });
  }

  // "<text> · <value>" as one fact: a short value (a time, a duration)
  // never goes to a line of its own.
  function glue(text, value) { return text + "\u00a0·\u00a0" + value; }

  function list(words) {
    if (words.length < 2) return words.join("");
    return words.slice(0, -1).join(", ") + " and " + words[words.length - 1];
  }

  // ------------------------------------------------------------ the bridge

  function applyTheme(theme) {
    if (!theme) return;
    var root = document.documentElement;
    var tokens = theme.tokens || {};
    Object.keys(tokens).forEach(function (k) {
      if (k.slice(0, 2) === "--" && typeof tokens[k] === "string") root.style.setProperty(k, tokens[k]);
    });
    root.style.colorScheme = theme.mode === "dark" ? "dark" : "light";
    root.classList.add("themed");
  }

  addEventListener("message", function (e) {
    if (e.source !== parent) return;
    var m = e.data;
    if (!m || m.v !== V || m.type !== "scarab:context" || !m.context) return;
    var prev = ctx;
    ctx = m.context;
    applyTheme(ctx.theme);
    var fresh = !prev || prev.token !== ctx.token || gateState(prev) !== gateState(ctx);
    if (!prev || gateState(prev) !== gateState(ctx)) {
      resolvedTries = 0;
      keptTries = 0;
    }
    if (fresh || waitingForAccess) load();
    else render();
  });

  var lastHeight = 0;
  var drawn = false; // nothing is reported before the first render
  function reportHeight() {
    if (!drawn) return;
    var height = Math.ceil(document.body.getBoundingClientRect().height);
    if (height !== lastHeight) {
      lastHeight = height;
      post({ type: "scarab:resize", height: height });
    }
  }
  new ResizeObserver(reportHeight).observe(document.body);

  // ------------------------------------------------------------ data

  // How long until the next read (ms), or null: not before the next context.
  function nextRead() {
    if (waitingForAccess) return null;
    var open = gateState(ctx) === "open";
    // A gate that just resolved: the plugin may still be keeping its view.
    var settling = !open && data && !(data.kept && data.kept.kind === "at_resolution") && resolvedTries < MAX_RESOLVED_TRIES;
    var retry = problem && problem.kind !== "no_snapshot" && problem.kind !== "bad_app";
    if (open || retry || settling) return POLL_MS;
    // An ended gate with no view kept yet: the plugin keeps one at its next
    // gate pass, so read again, less often each time.
    if (problem && problem.kind === "no_snapshot") return keptDelay;
    return null;
  }

  function schedule() {
    clearTimeout(timer);
    timer = null;
    var next = nextRead();
    if (next != null) timer = setTimeout(load, next);
  }

  function load() {
    clearTimeout(timer);
    if (!ctx || !ctx.token) return;
    var mine = ++seq;
    fetch("api/status", {
      headers: { Authorization: "Bearer " + ctx.token },
      cache: "no-store",
      credentials: "omit",
    }).then(function (res) {
      if (mine !== seq) return null;
      if (res.status === 401) {
        // Only Scarab's own refusal (code plugin_frame_session) asks the page
        // for a new token: keep what is shown and read again when the next
        // context brings one. Any other 401 is a plugin error.
        return res.json().then(function (b) { return b && b.code; }, function () { return null; }).then(function (code) {
          if (mine !== seq) return;
          if (code !== "plugin_frame_session") {
            // Not a refused token: show the error and keep reading, even
            // if an earlier refusal left the panel waiting for access.
            waitingForAccess = false;
            problem = { kind: "plugin_unreachable", status: 401 };
            return;
          }
          waitingForAccess = true;
          var now = Date.now();
          if (now - refusedAt >= REFUSED_EVERY_MS) {
            refusedAt = now;
            post({ type: "scarab:token-refused" });
          }
        });
      }
      waitingForAccess = false;
      if (res.status === 404) {
        return res.json().then(function (b) { return b && b.error; }, function () { return null; }).then(function (error) {
          if (mine !== seq) return;
          notReached = true;
          inputsOmitted = error === "inputs_omitted";
          problem = null;
          data = null;
        });
      }
      if (!res.ok) {
        problem = { kind: "plugin_unreachable", status: res.status };
        return null;
      }
      return res.json().then(function (body) {
        if (mine !== seq) return;
        notReached = false;
        if (gateState(ctx) !== "open") resolvedTries++;
        if (body && body.view) data = body;
        problem = body && body.error ? body.error : null;
        if (body && !body.view && !problem) problem = { kind: "plugin_unreachable" };
        if (problem && problem.kind === "no_snapshot") {
          keptDelay = Math.min(MAX_KEPT_DELAY_MS, POLL_MS * Math.pow(2, keptTries));
          keptTries++;
        } else keptTries = 0;
      });
    }, function () {
      if (mine === seq) problem = { kind: "plugin_unreachable" };
    }).catch(function () {
      if (mine === seq) problem = { kind: "plugin_unreachable" };
    }).then(function () {
      if (mine !== seq) return;
      render();
      schedule();
    });
  }

  // ------------------------------------------------------------ the view

  // "Open in Argo CD": whether it shows and the path it opens (links.js,
  // which step.html loads before this file).
  var links = self.argocdLinks;

  var STOPS = ["Argo renders your image", "Applied to the cluster", "Pods on your image", "Live"];

  function head(body) {
    var v = body.view, old = v.phase === "waiting";
    var path = links.dashboardPath(ctx && ctx.links, v);
    var link = path
      ? h("button", { class: "link", type: "button", "data-path": path }, "Open in Argo CD ↗")
      : null;
    return h("div", { class: "fh" },
      h("div", { class: "l" }, h("span", { class: "lb" }, "Argo CD"), h("span", { class: "m" }, words(body.app))),
      h("div", { class: "r" }, chip(v.sync, old), chip(v.health, old), link));
  }

  function subline(body) {
    var v = body.view;
    var rev = (v.phase === "waiting" ? "at\u00a0" : "target\u00a0") + short(v.revision);
    var when;
    if (body.kept && body.kept.kind === "at_resolution") {
      when = "as of\u00a0" + hms(body.kept.taken_at) + ", when the gate " + ended(body.gate.state);
    } else if (body.kept) {
      when = "as of\u00a0" + hms(body.kept.taken_at) + ", the last read before the gate " + ended(body.gate.state);
    } else {
      var age = since(body.observed_at);
      when = age == null ? "" : "updated\u00a0" + ago(age);
    }
    return h("div", { class: "sub" }, h("span", null, rev), when ? h("span", null, when) : null);
  }

  // With nothing else to show (`hasData` false) the box is the whole
  // panel: its title takes a line of its own, so the frame is not a single
  // cramped line at its smallest height.
  function problemBox(hasData) {
    var cls = hasData ? "stale" : "stale lone";
    if (waitingForAccess) {
      return h("div", { class: cls }, h("b", null, "Waiting for Scarab to renew this panel's access."),
        " What is shown is from " + (data ? hms(data.observed_at) : "before") + ".");
    }
    if (!problem) return null;
    var title, detail;
    if (problem.kind === "argocd_unreachable") {
      title = "Can't read Argo CD.";
      detail = "Scarab's broker answered " + (problem.status || "with no status") + ".";
    } else if (problem.kind === "bad_app") {
      title = "The gate's app input is not an Argo CD Application name.";
      detail = "";
    } else if (problem.kind === "connection_suspended") {
      title = "The Argo CD connection " + (problem.connection || "") + " is suspended.";
      detail = "The plugin reads it again once an org admin resumes it.";
    } else if (problem.kind === "connection_unknown") {
      title = "The plugin has no Argo CD connection " + (problem.connection || "") + ".";
      detail = "It reads its list of connections again every minute.";
    } else if (problem.kind === "no_snapshot") {
      title = "The plugin kept no view of this gate.";
      detail = "It keeps the view it reads when it answers a gate, or the last one read while the gate was open.";
    } else {
      title = "Can't reach the plugin.";
      detail = problem.status ? "Scarab answered " + problem.status + "." : "The request did not complete.";
    }
    var next = nextRead();
    var retry = problem.kind === "bad_app" || next == null ? "" : " Next try in " + Math.round(next / 1000) + "\u00a0s.";
    var rest = hasData
      ? " Below is what it reported at " + hms(data.observed_at) + ", " + ago(since(data.observed_at)) + "."
      : problem.kind === "no_snapshot" || problem.kind === "bad_app" ? "" : " There is nothing to show yet.";
    return h("div", { class: cls }, h("b", null, title), " " + detail + rest + retry);
  }

  function failure(v) {
    if (!v.failure) return null;
    return h("div", { class: "msg" }, h("span", { class: "lb" }, v.failure.title),
      v.failure.lines.map(function (l) { return h("span", { class: "m" }, words(l)); }));
  }

  function oldTags(v) { return list(v.pods.other_images.map(tagOf)) || "another image"; }

  function podCount(n) { return n + (n === 1 ? " Pod" : " Pods"); }

  // "<tag> is ready on 3 of 5 replicas.": the count is of the replicas the
  // workloads ask for. During a rollout there can be more Pods than that
  // (the new ones start before the old ones stop), and the squares show
  // every Pod.
  function readyOf(tag, p) { return tag + " is ready on " + p.ready + " of " + p.desired + (p.desired === 1 ? " replica." : " replicas."); }

  function headline(body) {
    var v = body.view, p = v.pods, tag = tagOf(v.image), op = v.operation || {};
    var clock = clockOf(body), has = clock.past ? " had run for " : " has run for ";
    var onImage = p.ready + p.starting + p.failing;
    var rest = p.other > 0
      ? (onImage === 0 ? "All " : "") + podCount(p.other) + " still run " + oldTags(v) + "."
      : "";
    var lines;
    switch (v.phase) {
      case "waiting": {
        var instead = v.rendered_instead.length
          ? "It still renders " + list(v.rendered_instead.map(tagOf)) + " from " + short(v.revision) + "."
          : "Its manifests do not name " + v.image + " yet.";
        var checked = before(v.reconciled_at, clock);
        // A sync Argo CD gave up on, of a revision that does not render the
        // image: not this gate's, so the gate waits; say so.
        var gaveUp = op.phase === "Failed" || op.phase === "Error"
          ? " Argo CD reports " + v.label + " at " + short(v.revision) + ". That revision does not render your image, so the gate keeps waiting."
          : "";
        lines = ["Argo CD has not picked up your commit yet.",
          instead + " By default Argo CD checks the gitops repository every 3 min unless a webhook tells it sooner" +
          (checked == null ? "." : "; the last check was " + checked + ".") + gaveUp];
        break;
      }
      case "syncing": {
        var hook = op.running_hook, ran = op.phase === "Running" ? since(op.started_at, clock.at) : null;
        var doing = hook
          ? "The " + hook.hook_type + " hook " + hook.name + has + dur(since(op.started_at, clock.at) || 0) + "."
          : ran != null ? "The sync" + has + dur(ran) + "." : "A sync is due: Argo CD reports " + v.sync + ".";
        lines = ["Argo CD is applying " + short(v.revision) + ".", doing + (rest ? " " + rest : "")];
        break;
      }
      case "progressing": {
        var startedAt = before(op.started_at, clock);
        var started = startedAt ? " Started " + startedAt + "." : "";
        // Degraded, but Argo CD has not given up: the gate keeps waiting.
        var degraded = v.health === "Degraded"
          ? " Argo CD reports Degraded and has not given up, so the gate keeps waiting."
          : "";
        lines = v.pods_known
          ? [readyOf(tag, p), (rest + started + degraded).trim()]
          : [tag + " is applied and rolling out.", "Argo CD did not return its resource tree, so the Pods are not counted." + started + degraded];
        break;
      }
      case "live": {
        var took = between(op.started_at, op.finished_at);
        lines = [v.pods_known ? readyOf(tag, p) : tag + " is live.",
          "Synced and Healthy at " + short(v.revision) + "." + (took != null ? " The sync took " + dur(took) + "." : "")];
        break;
      }
      case "sync_failed":
        lines = ["The sync of " + short(v.revision) + " failed.",
          (v.applied ? "" : "Its manifests were not applied. ") + rest];
        break;
      default: {
        var cannot = p.failing > 0 ? p.failing + (p.failing === 1 ? " new Pod cannot" : " new Pods cannot") + " run it. " : "";
        lines = [readyOf(tag, p), (cannot + rest).trim()];
      }
    }
    return [h("div", { class: "head" }, words(lines[0])), lines[1] ? h("div", { class: "sg" }, words(lines[1])) : null];
  }

  function tracker(body) {
    var v = body.view, op = v.operation || {}, p = v.pods, clock = clockOf(body);
    // Each stop's detail, as facts (facts()).
    var d = [[], [], [], []];
    if (v.stops[0] === "done") d[0] = [short(v.revision)];
    else if (v.stops[0] === "current") {
      var checked = since(v.reconciled_at, clock.at);
      d[0] = ["not yet", checked == null ? null : clock.past ? "checked at\u00a0" + hms(v.reconciled_at) : "checked\u00a0" + ago(checked)];
    }
    if (v.stops[1] === "current") {
      var ran = (clock.past ? "ran\u00a0" : "") + dur(since(op.started_at, clock.at) || 0);
      d[1] = [op.running_hook
        ? glue(op.running_hook.hook_type + " hook " + op.running_hook.name, ran)
        : op.phase === "Running" ? glue("syncing", ran) : v.sync];
    } else if (v.stops[1] === "failed") d[1] = [v.phase === "sync_failed" ? "sync failed" : "not applied"];
    else if (v.stops[1] === "done" && op.started_at) d[1] = [hms(op.started_at)];
    if (v.stops[2] !== "todo" && v.pods_known) {
      d[2] = [p.ready + " of " + p.desired + " replicas ready", p.failing ? p.failing + " cannot run" : null];
    }
    if (v.stops[3] === "done") d[3] = [op.finished_at ? glue("Synced + Healthy", hms(op.finished_at)) : "Synced + Healthy"];
    return h("div", { class: "trk" }, STOPS.map(function (name, i) {
      return h("div", { class: "stop " + v.stops[i] }, h("i"), h("span", { class: "lb" }, name), h("span", { class: "d" }, facts(d[i])));
    }));
  }

  function squares(v) {
    return h("span", { class: "sq" }, v.pod_list.map(function (pod) {
      var c = !pod.on_image ? "o" : pod.state === "ready" ? "n" : pod.state === "starting" ? "s" : "x";
      return h("i", { class: c, title: pod.name + (pod.reason ? ": " + pod.reason : "") });
    }));
  }

  function liveCell(v, c) {
    if (!v.pods_known) return h("span", { class: "dim" }, "not counted");
    if (!c.live.length) return h("span", { class: "dim" }, "no Pods");
    var single = c.live.length === 1 && c.live[0].starting === 0 && c.live[0].failing === 0;
    var unchanged = !c.requested && c.live.length === 1 && c.live[0].image === c.target;
    // One fact per image, as facts() lays them out: "5 on 7ab01d4" never
    // splits between the count and the tag.
    var parts = c.live.map(function (l) {
      var n = l.ready + l.starting + l.failing;
      var name = h("span", { class: "m" }, words(l.image ? tagOf(l.image) : "another image"));
      if (!c.requested || single) return [n + "\u00a0×\u00a0", name];
      if (l.starting === 0 && l.failing === 0) return [n + "\u00a0on\u00a0", name];
      var extra = [];
      if (l.starting) extra.push(l.starting + " starting");
      if (l.failing) extra.push(l.failing + " cannot run it");
      return [l.ready + "\u00a0on\u00a0", name, extra.length ? ", " + extra.join(", ") : ""];
    });
    var out = parts.map(function (p, i) {
      var after = i < parts.length - 1 ? "\u00a0·" : unchanged ? "\u00a0·\u00a0unchanged" : null;
      return [i ? " " : null, h("span", { class: "nb" }, p, after)];
    });
    return [h("span", { class: unchanged ? "dim" : "sg" }, out), c.requested ? squares(v) : null];
  }

  function table(v) {
    if (!v.containers.length) return null;
    var workloads = {};
    v.containers.forEach(function (c) { workloads[c.workload] = true; });
    var many = Object.keys(workloads).length > 1;
    var cells = [h("div", { class: "th" }, "container"), h("div", { class: "th" }, "target (what Argo applies)"), h("div", { class: "th" }, "live Pods")];
    v.containers.forEach(function (c, i) {
      var mine = c.target && c.target === v.image;
      var target = c.target
        ? [img(c.target, c.requested ? (mine ? "new" : "old") : ""),
           c.requested && !mine ? h("span", { class: "dim" }, words("not yours yet: you asked for " + tagOf(v.image))) : null]
        : h("span", { class: "dim" }, "not in git");
      cells.push(h("div", { class: "c0 m" + (i === 0 ? " first" : "") }, c.name, many ? h("span", { class: "w" }, c.workload) : null));
      cells.push(h("div", { class: "c1" }, target));
      cells.push(h("div", { class: "c2" }, liveCell(v, c)));
    });
    return h("div", { class: "ctable" }, cells);
  }

  function changes(v) {
    if (!v.changes.length) {
      return v.phase === "waiting"
        ? h("details", null, h("summary", null, "Target vs live ", h("span", { class: "m" }, "·\u00a0no difference at\u00a0" + short(v.revision))))
        : null;
    }
    if (v.phase !== "syncing" && v.phase !== "sync_failed" && v.phase !== "waiting") return null;
    var where = list(v.changes.map(function (c) { return c.workload; }).filter(function (w, i, a) { return a.indexOf(w) === i; }));
    var lines = [];
    v.changes.forEach(function (c) {
      lines.push(h("span", { class: "ctx" }, "  - name: ", words(c.container), "\n"));
      if (c.live) lines.push(h("span", { class: "del" }, "-   image: ", words(c.live), "\n"));
      lines.push(h("span", { class: "add" }, "+   image: ", words(c.target), "\n"));
    });
    var n = v.changes.length;
    return h("details", { open: v.phase === "sync_failed" ? "" : null },
      h("summary", null, "Target vs live ", h("span", { class: "m" }, "·\u00a0", facts([where, n + (n === 1 ? " image" : " images")]))),
      h("pre", { class: "diff" }, lines));
  }

  function usual(body) {
    var v = body.view, clock = clockOf(body);
    if ((v.phase !== "syncing" && v.phase !== "progressing") || !v.history.length) return null;
    var op = v.operation || {};
    var so = since(op.started_at, clock.at);
    var took = v.history.map(function (s) { return between(s.started_at, s.deployed_at); })
      .filter(function (x) { return x != null && x >= 0; });
    if (!took.length) return null;
    var lo = Math.min.apply(null, took), hi = Math.max.apply(null, took);
    var range = lo === hi ? dur(lo) : dur(lo) + " to " + dur(hi);
    var last = took.length === 1 ? "The last sync took " + range + "." : "The last " + took.length + " syncs took " + range + ".";
    var running = so != null && op.phase === "Running"
      ? (clock.past ? "This sync had run for " + dur(so) + ". " : dur(so) + " so far. ")
      : "";
    return h("div", { class: "usual" }, running + last);
  }

  function foot(body) {
    var left = body.kept
      ? "kept from\u00a0" + hms(body.kept.taken_at) + ". Argo CD may have moved on since."
      : "reads Argo CD every " + POLL_MS / 1000 + "\u00a0s";
    return h("div", { class: "foot" }, h("span", null, left), h("span", null, "read-only"));
  }

  function render() {
    var out = [];
    var stale = !!problem || waitingForAccess;
    if (notReached && !data) {
      // No wait to show: why depends on where the gate is.
      var state = gateState(ctx);
      out.push(h("p", { class: "quiet" }, inputsOmitted
        ? "Scarab left this gate's inputs out because they are too large, so the panel cannot read the rollout."
        : state === "skipped" ? "This gate was skipped."
        : state === "cancelled" ? "The Run was cancelled before this gate waited."
        : "This gate has not started waiting yet. The panel shows the rollout once it does."));
    } else if (!data) {
      var box = problemBox(false);
      out.push(box || h("p", { class: "quiet" }, ctx ? "Reading Argo CD…" : ""));
    } else {
      var v = data.view;
      out.push(head(data), subline(data), problemBox(true));
      out.push(h("div", { class: "body" }, failure(v), headline(data), tracker(data), table(v), changes(v), usual(data)));
      out.push(foot(data));
    }
    document.body.classList.toggle("isstale", stale && !!data);
    drawn = true;
    root.replaceChildren.apply(root, out.filter(Boolean));
    reportHeight();
  }

  root.addEventListener("click", function (e) {
    var b = e.target.closest ? e.target.closest("button[data-path]") : null;
    if (b) post({ type: "scarab:open-link", link: links.DASHBOARD, path: b.getAttribute("data-path") });
  });

  post({ type: "scarab:ready" });
})();
