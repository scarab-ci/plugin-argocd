// node --test src/ui/assets/links.test.mjs
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

import links from "./links.js";

const { DASHBOARD, hasLink, appPath, dashboardPath } = links;
const view = { app_name: "payments-api", app_namespace: "argocd" };

test("the slot the panel names is the one the manifest declares", () => {
  const manifest = JSON.parse(
    readFileSync(new URL("../../../manifest.json", import.meta.url), "utf8"),
  );
  assert.deepEqual(Object.keys(manifest.links), [DASHBOARD]);
});

test("without a bound dashboard link there is no button", () => {
  for (const bound of [undefined, null, "dashboard", [], ["other"]]) {
    assert.equal(dashboardPath(bound, view), null, String(bound));
  }
  assert.equal(hasLink(["other", "dashboard"], "dashboard"), true);
  assert.equal(dashboardPath(["dashboard"], view), "/applications/argocd/payments-api");
});

test("an Application with no namespace opens at /applications/<name>", () => {
  for (const ns of [undefined, null, "", 7]) {
    assert.equal(
      appPath({ app_name: "payments-api", app_namespace: ns }),
      "/applications/payments-api",
      String(ns),
    );
  }
});

test("an Application with a namespace opens at /applications/<namespace>/<name>", () => {
  assert.equal(appPath(view), "/applications/argocd/payments-api");
});

test("each segment is encoded", () => {
  assert.equal(
    appPath({ app_name: "a b?#", app_namespace: "ns&x" }),
    "/applications/ns%26x/a%20b%3F%23",
  );
});

// Scarab refuses an open-link path that holds %2f, %5c, %2e, %25 or `;`
// before its query. Kubernetes names are DNS-1123 (lower-case letters,
// digits, `-` and `.`), which encodeURIComponent leaves as they are, so a
// path built from them holds none of those.
test("DNS-1123 names pass through unencoded, with nothing Scarab refuses", () => {
  const names = ["payments-api", "a", "web.prod-2", "0-x.y-z", "argo-cd"];
  for (const name of names) {
    for (const ns of ["", "argocd", "team-a"]) {
      const path = appPath({ app_name: name, app_namespace: ns });
      assert.equal(path, "/applications/" + (ns ? ns + "/" : "") + name);
      assert.doesNotMatch(path, /%|;/, path);
    }
  }
});

test("an empty, `.` or `..` segment gives no path", () => {
  for (const name of [undefined, null, 1, "", ".", ".."]) {
    assert.equal(appPath({ app_name: name, app_namespace: "argocd" }), null, String(name));
    assert.equal(dashboardPath(["dashboard"], { app_name: name }), null, String(name));
  }
  for (const ns of [".", ".."]) {
    assert.equal(appPath({ app_name: "payments-api", app_namespace: ns }), null, ns);
  }
  assert.equal(appPath({ app_name: "..." }), "/applications/...");
  assert.equal(appPath(null), null);
  assert.equal(appPath(undefined), null);
});

// In the frame there is no `module`: the script sets `self.argocdLinks`, and
// step.html must load it before app.js, which reads that global.
test("the panel reads it as self.argocdLinks, loaded before app.js", () => {
  const read = (name) => readFileSync(new URL(name, import.meta.url), "utf8");
  const frame = { self: {} };
  vm.runInNewContext(read("links.js"), frame);
  assert.equal(
    frame.self.argocdLinks.dashboardPath(["dashboard"], view),
    "/applications/argocd/payments-api",
  );
  const html = read("step.html");
  const first = html.indexOf('<script src="links.js" defer></script>');
  const app = html.indexOf('<script src="app.js" defer></script>');
  assert.ok(first !== -1 && app !== -1 && first < app, html);
  assert.match(read("app.js"), /\bself\.argocdLinks\b/);
});
