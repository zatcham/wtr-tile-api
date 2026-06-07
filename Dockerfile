# ── Build ────────────────────────────────────────────────────────────────────
FROM golang:1.22 AS build
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# modernc.org/sqlite is pure Go — no CGO needed.
# CGO_ENABLED=0 gives a fully static binary that runs in scratch.
RUN CGO_ENABLED=0 GOOS=linux go build \
    -ldflags="-s -w" \
    -o wtr-tile-api \
    ./cmd/server

# ── Runtime ───────────────────────────────────────────────────────────────────
# scratch image: just the binary + CA certs for the HTTPS download of the CSV.
FROM scratch

COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /app/wtr-tile-api /wtr-tile-api

# SQLite database lives on a named volume so it persists across restarts.
VOLUME /data

ENV WTR_DB_PATH=/data/wtr.db
ENV WTR_LISTEN_ADDR=:8080

EXPOSE 8080

ENTRYPOINT ["/wtr-tile-api"]