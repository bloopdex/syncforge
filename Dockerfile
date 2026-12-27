# The SyncForge container image, built by the release workflow from the static musl binaries
# (syncforge-amd64 / syncforge-arm64 next to this file). Distroless: CA certificates for tls: verify-full, no shell,
# runs as an unprivileged user. Usage: docs/install.md.
FROM gcr.io/distroless/static-debian12:nonroot
ARG TARGETARCH
LABEL org.opencontainers.image.title="SyncForge" \
      org.opencontainers.image.description="Reliable, verifiable data synchronization" \
      org.opencontainers.image.source="https://github.com/bloopdex/syncforge" \
      org.opencontainers.image.licenses="MIT"
COPY --chmod=0755 syncforge-${TARGETARCH} /usr/local/bin/syncforge
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/syncforge"]
CMD ["--help"]
