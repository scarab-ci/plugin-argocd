# plugin-argocd

The Argo CD plugin for [Scarab](https://github.com/thulasi-ram/scarab-ci). It
provides one gate, `wait-live`: a Step that invokes
`plugin:<installation>/wait-live` waits until Argo CD reports the Application
synced, healthy and running the given image, and then passes the synced
revision to the Steps after it. It reads Argo CD only through Scarab's broker,
which holds the Argo CD token and allows the `GET` requests `manifest.json`
lists. One installation can read several Argo CDs, one connection each
([Several Argo CDs in one installation](#several-argo-cds-in-one-installation)).

It needs Scarab 0.24.0 or later: its manifest declares `multiple` on the
`argocd` connection slot and `per_connection_of` on the `dashboard` link,
which earlier servers refuse.

Usage: [Deploying with Argo CD](https://thulasi-ram.github.io/scarab-ci/usage/deploying-with-argo-cd/).

## Install

An org admin installs it like any other plugin:

1. Fetch the manifest at a full commit of this repository:
   `github.com/scarab-ci/plugin-argocd//manifest.json@<commit>`.
2. Install the image built from the same commit, pinned by digest. Each push
   to `main` publishes `ghcr.io/scarab-ci/plugin-argocd` for linux/amd64 and
   linux/arm64, tagged `sha-<commit>` and `edge`; read the digest with

   ```sh
   docker buildx imagetools inspect ghcr.io/scarab-ci/plugin-argocd:sha-<commit>
   ```

3. Bind the `argocd` connection slot to your Argo CD URL with a bearer token,
   and add the installation to a plugin list. The installation's page binds
   the connection named `default`; bind more with the API
   ([Several Argo CDs in one installation](#several-argo-cds-in-one-installation)).
   See [What a pipeline author can read](#what-a-pipeline-author-can-read)
   before you pick the token.
4. Optional: on the plugin's page in Scarab, set the URL of the `dashboard`
   link to the address people open Argo CD at. The step panel then shows
   "Open in Argo CD". The form starts with the `argocd` connection's URL,
   which works only if people open Argo CD at that address; if the
   connection points at an in-cluster Service, replace it. Without the link
   the panel shows no "Open in Argo CD". The link is set once per
   connection: a gate's panel opens the address set for the connection the
   gate chose.
5. Optional: give the installation storage. The step panel then keeps the
   view of each gate that has ended across restarts of the plugin.

### Upgrading an installation of an earlier release

It keeps working after the upgrade: its
`argocd` binding becomes the connection named `default`, and its `dashboard`
link becomes the link of `default`. The new manifest asks for more than the
old one (`multiple` on the `argocd` slot, `per_connection_of` on the
`dashboard` link), so Scarab asks for your passkey to approve the upgrade.

## Verify a release

The image of a release is signed with
[cosign](https://docs.sigstore.dev/cosign/), and has a build provenance (which
workflow built it, from which commit) and an SBOM for each platform. They help
you check that what you install is what this repository built. They do not say
that it has no bugs.

Releases up to `v0.3.1` have none of this, and the commands below fail on them.

There is no public key to fetch. The signature's certificate names the workflow
file and the tag it ran for, and GitHub vouches for both:

| | |
|---|---|
| Identity | `https://github.com/scarab-ci/plugin-argocd/.github/workflows/image.yml@refs/tags/v<version>` |
| Issuer | `https://token.actions.githubusercontent.com` |

Use cosign 3.1.7 or later:

```sh
VERSION=X.Y.Z
DIGEST=$(docker buildx imagetools inspect "ghcr.io/scarab-ci/plugin-argocd:$VERSION" --format '{{.Manifest.Digest}}')

cosign verify "ghcr.io/scarab-ci/plugin-argocd@$DIGEST" \
  --certificate-identity "https://github.com/scarab-ci/plugin-argocd/.github/workflows/image.yml@refs/tags/v$VERSION" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Add `--certificate-github-workflow-sha <commit>`, with the commit you install
`manifest.json` at, to check that the image was built from the same one. Then
install the image by the digest you checked.

The provenance and the SBOMs need the [GitHub CLI](https://cli.github.com/),
signed in:

```sh
gh attestation verify "oci://ghcr.io/scarab-ci/plugin-argocd@$DIGEST" \
  --repo scarab-ci/plugin-argocd \
  --cert-identity "https://github.com/scarab-ci/plugin-argocd/.github/workflows/image.yml@refs/tags/v$VERSION"
```

Add `--predicate-type https://cyclonedx.org/bom` to check the SBOMs instead, and
`--format json` to get their text.

Images of main (`edge`, `sha-<commit>`) are signed too, with `@refs/heads/main`
at the end of the identity. A release is built again from the same commit, so its
digest is not the one of `sha-<commit>`. `sha-<commit>` is set before the image
is signed, and stays when the signing fails. `candidate-v<version>` is a
release's image before its scan: do not install it.

A release is scanned for known CVEs before its version tag is set, and the newest
release every Monday (`.github/workflows/image-scan.yml`).

## Several Argo CDs in one installation

The `argocd` slot holds up to 32 connections, one per Argo CD, each with its
own URL and token. A step picks one by name, and a step that names none uses
`default`:

```yaml
- id: live-qa
  needs: [bump]
  invoke:
    plugin: argocd-nonprod/wait-live
    connections: { argocd: qa }
  with:
    app: payments-api
    image: ${{ outputs.bump.image }}
  gate: { expires_after: 1800 }
```

Bind a named connection with the API, which asks for your passkey:

```sh
curl -X PUT "$SCARAB/v1/orgs/acme/plugins/argocd-nonprod/slots/argocd/connections/qa" \
  -d '{"base_url": "https://argocd-qa.example.com", "credential": "…"}'
```

The plugin's Pod can read every Argo CD bound in its installation, for any
Run. Keep Argo CDs that must stay apart in separate installations, such as
`argocd-prod` with `prod-us` and `prod-eu`, and `argocd-nonprod` with
`staging`, `qa` and `dev`, and list each installation only in the plugin
lists of the Environments that may use it. Scarab's
[Several connections in one slot](https://thulasi-ram.github.io/scarab-ci/get-started/deploy-helm/#several-connections-in-one-slot)
has the details.

What the plugin does with each connection:

- It reads the list of connections from Scarab when it starts, on each check
  (every minute) and on each gate pass (every 15 s).
- Each wait reads only the Argo CD of the connection its Run chose. The
  step panel does the same, and its short-lived read cache is kept per
  connection, so a `qa` gate is never shown a `staging` read of the same
  Application and image.
- While an org admin has a connection suspended, the plugin does not read
  it. Its waits stay open, and the Run page's note on each says the
  connection is suspended. Once it is resumed, the next gate pass reads
  them.
- Scarab refuses a Run that names a connection the installation does not
  have. If a wait names one the plugin's list does not hold (bound since
  the last read of the list, say), the wait stays open, the plugin logs a
  warning, and it reads the wait once the list has it. It never reads
  another connection in its place.
- When Argo CD or Scarab's broker refuses or fails a read, the wait stays
  open and is read again on the next pass. The Run page's note on it names
  the connection and says what went wrong. It never holds the response's
  text, which is only in the plugin's log. A 401, 403 or 404 from Argo CD is
  noted at once, anything else after three failed passes in a row (45 s).
  Argo CD answers 403 for an Application that does not exist as well as for
  one its token may not read, so that note names both.

## What a pipeline author can read

The `app` input of `wait-live` is free text. Anyone who can write a
pipeline that runs in your org can name any Application the Argo CD token
can read, and the step panel then shows it to everyone who can see that
Run: its sync and health state, the images of its workloads, its Pod names
and the messages Argo CD reports for them.

The plugin applies no list of its own. The Argo CD token's project scope is
the only limit. Use a token of an Argo CD project role (or an account whose
RBAC policy grants `get` on `applications` in the projects your pipelines
deploy to), not an admin token.

## The step panel

The manifest asks for `contribute_ui` and declares one `step_panel` page. On
a Run, below each `wait-live` step, Scarab shows it in a sandboxed frame. It
answers one question for the person waiting: is my image serving yet?

- One sentence, such as "9f3c2e1 is ready on 3 of 5 replicas."
- A tracker with four stops: Argo renders your image, applied to the
  cluster, Pods on your image, live.
- For each container, the image the target manifests name next to the
  images the live Pods run, with one square per Pod.
- The image lines Argo CD will change, while a sync is due or has failed.

It covers every state of the rollout: Argo CD has not seen the new
revision, syncing, Pods rolling, live, sync failed and degraded. It shows a
failed state only when the gate fails: a Degraded Application that Argo CD
has not given up on (no progress deadline passed) shows as syncing or
rolling, and the gate keeps waiting.

While the gate is open the panel reads Argo CD every 5 s. Once the gate has
passed, failed, expired or been cancelled, it shows a view the plugin kept,
not Argo CD's state now:

- passed or failed by the plugin: the view it read when it answered the
  gate;
- expired, rejected or cancelled: the last view read while the gate was
  open. That is the newer of the panel's last read and the plugin's own
  last read of the gate, which has no Pods.

Each view belongs to one wait: the Run, the gate step and the attempt. When
the panel cannot reach the plugin or Argo CD, it says so over the last view
it had. When Scarab refuses its token, it asks the Run page for a new one
and keeps what it shows until the new one arrives. It has no buttons that
change anything.

When an org admin has set the `dashboard` link, the panel's header shows
"Open in Argo CD". It asks the Run page to open
`/applications/<namespace>/<name>` (or `/applications/<name>` when Argo CD
reports no namespace for the Application) under that address. When the
name or the namespace is `.` or `..`, the panel shows no link. The plugin
never sees the address: Scarab sends the panel only the names of the links
that are set.

The panel and the Run page talk over Scarab's frame bridge, each message
`{type, v: 1, …}`:

| Message | From | What it does |
|---|---|---|
| `scarab:ready` | panel | asks for the context |
| `scarab:context` | Run page | the theme, the step's gate state, the frame token, and `links`: the names of the links an admin has set |
| `scarab:resize` | panel | the panel's height |
| `scarab:open-link` | panel | `{link: "dashboard", path: "/applications/…"}`: asks the Run page to open the path under the `dashboard` link's address |
| `scarab:token-refused` | panel | `/ui/api/status` answered 401; sent at most once in 10 s, and the panel waits for the next `scarab:context` |

The plugin serves it on the port Scarab names (`SCARAB_ENDPOINT_PORT`):

- `/ui/step.html`, `/ui/app.js`, `/ui/links.js`, `/ui/style.css` and the
  fonts under `/ui/fonts/`: the page, built into the binary. Scarab serves these files
  without a credential, so anyone with the installation id can read them.
  They hold no data and no secret. A frame may load fonts only from its own
  path, so the plugin serves the Inter and JetBrains Mono files the Scarab
  web UI uses.
- `/ui/api/status`: the view of one wait. Scarab calls it with the
  `x-scarab-frame-context` header, which names the Run, the gate step, the
  gate's chosen connection and, once the wait is reached, the gate's `app`
  and `image`. The plugin reads the Argo CD of that connection. It never
  sees the viewer's credential. 400 without a valid context, 404 when the
  context has no gate inputs.

The Pods come from one more read rule, `GET
/api/v1/applications/*/resource-tree`. The managed resources list only what
Argo CD applies from git; after a sync the Deployment there names the new
image only, so it cannot say which Pods still run the old one, or which new
Pods are ready.

## Screenshots

Captured with the preview, which runs the panel with fixed Argo CD data and
no Scarab or Argo CD:

```sh
cargo run --example preview      # then open http://127.0.0.1:8099/
```

`preview/index.html` mounts the frame as Scarab's Run page does and has
switches for the state, the theme and the width; the query string sets them
(`?state=progressing&theme=dark&width=phone`).

| State | Light | Dark |
|-------|-------|------|
| Argo CD has not seen the revision | ![](docs/screenshots/waiting-light.png) | ![](docs/screenshots/waiting-dark.png) |
| Syncing | ![](docs/screenshots/syncing-light.png) | ![](docs/screenshots/syncing-dark.png) |
| Pods rolling | ![](docs/screenshots/progressing-light.png) | ![](docs/screenshots/progressing-dark.png) |
| Live | ![](docs/screenshots/live-light.png) | ![](docs/screenshots/live-dark.png) |
| Sync failed | ![](docs/screenshots/sync_failed-light.png) | ![](docs/screenshots/sync_failed-dark.png) |
| Degraded | ![](docs/screenshots/degraded-light.png) | ![](docs/screenshots/degraded-dark.png) |
| Plugin unreachable | ![](docs/screenshots/unreachable-light.png) | ![](docs/screenshots/unreachable-dark.png) |

## Develop

```sh
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
node --test src/ui/assets/links.test.mjs
docker build -t plugin-argocd .
```

The tests run the plugin against a fake broker and a fake Argo CD, both in
process: no database and no network calls. `src/ui/assets/links.js` holds
the panel's "Open in Argo CD" rule (whether the link shows, and its path);
`node --test` runs its tests, with no browser. The `scarab-plugin`
dev-dependency (the manifest types and the read-rule matcher Scarab's broker
uses) is pinned to the Scarab tag `v0.24.0`, the first release with `multiple` and
`per_connection_of`.

`tests/fixtures/broker_routes.json` lists the broker routes this plugin calls,
and `tests/broker_routes.rs` checks it calls no others. Scarab keeps a copy at
`crates/scarab-server/tests/fixtures/plugins/argocd-broker-routes.json` and
checks its broker serves each one. When this file changes, change that copy
in the same release.

### Release

Tag `v<version>` on `main`. The tag's `image` run builds, scans and signs the
image, and then tags it `<version>`, `<major>.<minor>` and `latest`. When the
scan finds a critical CVE with a fix, or a base image past its end of life, the
run fails and no version tag is set. Fix it on `main` and tag the next version.

## License

AGPL-3.0-only, as Scarab.

The panel's fonts in `src/ui/assets/fonts/` are not under the AGPL: Inter
(Copyright 2016 The Inter Project Authors) and JetBrains Mono (Copyright
2020 The JetBrains Mono Project Authors), both under the SIL Open Font
License 1.1. The licence texts are beside them, `OFL-Inter.txt` and
`OFL-JetBrainsMono.txt`. The files are the latin subsets from
`@fontsource/inter` and `@fontsource/jetbrains-mono` 5.2.8.
