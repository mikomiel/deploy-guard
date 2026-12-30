# syntax=docker/dockerfile:1

# Build the static binary for the target platform on the builder platform.
FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.27.5-bookworm@sha256:d0734662b38262ef9459e5e277c06ecc8764b0e0fe423832aad928f1be565a65 AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
# Zero third-party dependencies; add go.sum and go mod download when deps are introduced.
COPY . .
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" \
    go build -trimpath -ldflags "-s -w -X github.com/mikomiel/deploy-guard/internal/buildinfo.versionOverride=${VERSION}" \
    -o /out/deploy-guard ./cmd/deploy-guard

FROM gcr.io/distroless/static-debian13:nonroot@sha256:89e00a7e78df216bcbf495e7f43135f03ddbd3e98024a4104731872d6c8cf3c6
LABEL org.opencontainers.image.title="deploy-guard" \
      org.opencontainers.image.description="Automated delivery coordinator, durable deploy queue, manifest runner, and drift engine" \
      org.opencontainers.image.source="https://github.com/mikomiel/deploy-guard" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY LICENSE /licenses/LICENSE
COPY --from=build /out/deploy-guard /usr/local/bin/deploy-guard
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/deploy-guard"]
