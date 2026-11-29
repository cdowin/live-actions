# Bases are pinned by digest; bump them on purpose, not by accident.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS builder

RUN apk add --no-cache git nodejs npm

WORKDIR /app

# Install frontend dependencies
COPY frontend/package*.json frontend/
RUN cd frontend && npm ci

# Copy all sources
COPY . .

# Build frontend (outputs to static/dist/)
RUN cd frontend && npm run build

# Build Go binary (go:embed picks up static/dist/ and config/)
ARG TARGETARCH TARGETOS
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o live-actions

# Final stage — single binary
FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f

WORKDIR /app

COPY --from=builder /app/live-actions /usr/local/bin/

RUN mkdir -p /app/data && chown 65532:65532 /app/data

# Run as an unprivileged user; a mounted data volume must be writable by 65532.
USER 65532:65532

CMD ["live-actions"]