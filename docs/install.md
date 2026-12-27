# Installing SyncForge

SyncForge is one self-contained executable. Pick whichever of these suits the host.

## Release binaries

Every [release](https://github.com/bloopdex/syncforge/releases) has:

| File | Platform |
|---|---|
| `syncforge-<version>-x86_64-unknown-linux-musl` | Linux x86_64, static (any distribution) |
| `syncforge-<version>-aarch64-unknown-linux-musl` | Linux arm64, static (Graviton, Ampere, Raspberry Pi 4/5 with a 64-bit OS) |
| `syncforge-<version>-aarch64-apple-darwin` | macOS on Apple silicon |
| `syncforge-<version>-x86_64-pc-windows-msvc.exe` | Windows x86_64 |
| `SHA256SUMS` | Checksums of all of the above |

Check the download before you run it:

```sh
v=4.0.0; f=syncforge-$v-x86_64-unknown-linux-musl
curl -fsSLO https://github.com/bloopdex/syncforge/releases/download/v$v/$f
curl -fsSLO https://github.com/bloopdex/syncforge/releases/download/v$v/SHA256SUMS
sha256sum -c --ignore-missing SHA256SUMS        # macOS: shasum -a 256 -c --ignore-missing SHA256SUMS
install -m 0755 $f /usr/local/bin/syncforge
syncforge --version
```

On macOS, a binary downloaded by a browser is quarantined; `xattr -d com.apple.quarantine syncforge` clears it
(the binaries are not notarized). Downloads made with `curl` are not quarantined.

## Container image

`ghcr.io/bloopdex/syncforge:<version>` (and `:latest`), for linux/amd64 and linux/arm64. It is built from the same
static binaries on a distroless base, so it has CA certificates and no shell, and it runs as an unprivileged user.
The working directory is `/work`. Mount the configuration there; the state store is created next to it, so the
mount must be writable by uid 65532.

```sh
docker run --rm --init -v "$PWD:/work" -e SRC_PW -e DST_PW ghcr.io/bloopdex/syncforge:4.0.0 run
docker run -d --init --name syncforge -p 127.0.0.1:7878:7878 -v "$PWD:/work" -e SRC_PW -e DST_PW -e SF_API_TOKEN \
  ghcr.io/bloopdex/syncforge:4.0.0 serve --listen 0.0.0.0:7878 --allow-remote-plaintext \
  --token-env SF_API_TOKEN --every 5m
```

`--init` (compose: `init: true`) runs a minimal init as PID 1, so `docker stop` ends SyncForge at once instead of
after the 10-second timeout: a process that is PID 1 itself ignores SIGTERM. Stopping mid-run is safe; the next
run resumes from the last committed batch.

The second example lets the API listen on the container's own interface; the published port is bound to the
host's loopback, so the token still never leaves the host unencrypted (see [the API](api.md#exposing-it)).

## From source

Rust 1.89 or later:

```sh
cargo install --locked --git https://github.com/bloopdex/syncforge --tag v4.0.0 syncforge-cli
```

This also covers platforms without a release binary, such as Intel Macs or FreeBSD.
