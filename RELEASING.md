# Releasing

Checklist for cutting a release of Argus. Work happens on `main`.

## 1. Bump the version

1. Update the root package version in `Cargo.toml`:

   ```toml
   [package]
   version = "X.Y.Z"
   ```

2. Refresh the lockfile so `Cargo.lock` records the new version:

   ```sh
   cargo check -p argus
   ```

3. Update `CHANGELOG.md`: rename the `## [Unreleased]` section to `## [X.Y.Z] - YYYY-MM-DD`, open a fresh empty `## [Unreleased]` above it, and update the reference links at the bottom:

   ```markdown
   [Unreleased]: https://github.com/isSerge/argus/compare/vX.Y.Z...HEAD
   [X.Y.Z]: https://github.com/isSerge/argus/releases/tag/vX.Y.Z
   ```

## 2. Pre-release checks

Run the full gate before tagging:

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo nextest run --workspace
cargo nextest run --workspace --all-features
```

## 3. Commit, tag, and push

1. Commit the release changes:

   ```sh
   git add Cargo.toml Cargo.lock CHANGELOG.md
   git commit -m "chore: release vX.Y.Z"
   ```

2. Create an annotated tag and push both:

   ```sh
   git tag -a vX.Y.Z -m "Argus vX.Y.Z"
   git push origin main
   git push origin vX.Y.Z
   ```

## 4. GitHub Release

Create a GitHub Release for `vX.Y.Z` (via the GitHub UI or `gh release create vX.Y.Z`) and paste the matching `CHANGELOG.md` section as the release notes.

## Docker images

Pushing a `v*` tag, Docker-relevant `main` changes, or `workflow_dispatch` triggers [`.github/workflows/docker-publish.yml`](./.github/workflows/docker-publish.yml). Images use [Buildx SLSA provenance/SBOM attestations](https://docs.docker.com/build/metadata/attestations/) and [Cosign keyless signing](https://docs.sigstore.dev/cosign/signing/signing_with_containers/) via [GitHub Actions OIDC](https://docs.github.com/actions/security-for-github-actions/security-hardening-your-deployments/about-security-hardening-with-openid-connect). The [OCI image-index](https://github.com/opencontainers/image-spec/blob/main/image-index.md) digest is [verified](https://docs.sigstore.dev/cosign/verifying/verify/) before consumer tags are created; platform manifests are outside the signature scope. Internal `build-<run-id>*` tags are unsigned staging artifacts.

Consumer tags: `X.Y.Z`, `X.Y`, `X` for `v*` pushes; `latest` and `sha-<short-sha>` for `main`/non-tag publications. `main` publishes only when Docker-relevant paths changed (`src/**`, `crates/**`, `migrations/**`, `Cargo.toml`, `Cargo.lock`, `Dockerfile`, `.dockerignore`, or the workflow file itself); tag and manual runs always build; pull requests build and smoke-test the image on both architectures without publishing.

To verify a pulled image by consumer tag:

```sh
cosign verify --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp 'https://github.com/<owner>/<repo>/\.github/workflows/docker-publish\.yml@.*' \
  ghcr.io/<owner>/<repo>:X.Y.Z
docker buildx imagetools inspect ghcr.io/<owner>/<repo>:X.Y.Z   # per-arch manifests plus attestation manifests (platform unknown/unknown)
```
