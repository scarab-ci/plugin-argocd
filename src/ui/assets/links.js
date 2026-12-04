// The panel's "Open in Argo CD": whether it shows, and the path it asks
// the Run page to open under the `dashboard` link. Kept apart from app.js
// and free of the page, so `node --test src/ui/assets/links.test.mjs` runs
// it. A classic script: step.html loads it before app.js, which reads it
// as `self.argocdLinks`; node reads it as `module.exports`.
"use strict";
(function (out) {
  // The manifest's link slot for Argo CD's web UI.
  var DASHBOARD = "dashboard";

  // Is the link slot `name` among `links`, the bound slots the context
  // lists?
  function hasLink(links, name) {
    return Array.isArray(links) && links.indexOf(name) !== -1;
  }

  // One path segment, encoded; null when it is empty, `.` or `..`, which a
  // URL parser drops or walks up from. Kubernetes names are DNS-1123, so
  // encodeURIComponent leaves them as they are.
  function segment(s) {
    if (typeof s !== "string" || s === "" || s === "." || s === "..") return null;
    return encodeURIComponent(s);
  }

  // The Application's page in Argo CD's web UI, as a path under the
  // dashboard link: /applications/<namespace>/<name>, or
  // /applications/<name> when the view names no namespace. Null when a
  // segment it names is empty, `.` or `..`.
  function appPath(v) {
    if (!v) return null;
    var name = segment(v.app_name);
    if (name === null) return null;
    var ns = typeof v.app_namespace === "string" ? v.app_namespace : "";
    if (ns === "") return "/applications/" + name;
    ns = segment(ns);
    return ns === null ? null : "/applications/" + ns + "/" + name;
  }

  // The path "Open in Argo CD" opens for view `v`, given the bound
  // `links`; null means the panel shows no button.
  function dashboardPath(links, v) {
    return hasLink(links, DASHBOARD) ? appPath(v) : null;
  }

  out.DASHBOARD = DASHBOARD;
  out.hasLink = hasLink;
  out.appPath = appPath;
  out.dashboardPath = dashboardPath;
})(typeof module === "object" && module.exports ? module.exports : (self.argocdLinks = {}));
