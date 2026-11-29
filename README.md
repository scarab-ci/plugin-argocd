# plugin-argocd

The Argo CD plugin for [Scarab](https://github.com/thulasi-ram/scarab-ci). It
provides one gate, `wait-live`: a Step that invokes
`plugin:<installation>/wait-live` waits until Argo CD reports the Application
synced, healthy and running the given image, and then passes the synced
revision to the Steps after it. It reads Argo CD only through Scarab's broker,
which holds the Argo CD token and allows the `GET` requests `manifest.json`
lists.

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
   and add the installation to a plugin list.

## Develop

```sh
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
docker build -t plugin-argocd .              # the plugin image
docker build --target fake -t fake-argocd .  # a fake Argo CD for tests
```

The tests run the plugin against a fake broker and a fake Argo CD, both in
process: no database and no network calls. The `scarab-plugin`
dev-dependency (the manifest types and the read-rule matcher Scarab's broker
uses) is pinned to a Scarab release tag.

`tests/fixtures/broker_routes.json` lists the broker routes this plugin calls,
and `tests/broker_routes.rs` checks it calls no others. Scarab keeps a copy at
`crates/scarab-server/tests/fixtures/plugins/argocd-broker-routes.json` and
checks its broker serves each one. When this file changes, change that copy
in the same release.

The `fake` image (`ghcr.io/scarab-ci/fake-argocd`) is what Scarab's
end-to-end suite runs as Argo CD.

## License

AGPL-3.0-only, as Scarab.
