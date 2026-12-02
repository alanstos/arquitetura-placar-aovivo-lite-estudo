# Shared image for every Go service. Build from the repo root:
#   docker build -f deploy/go.Dockerfile --build-arg SERVICE=ingestion-api .
FROM golang:1.26-alpine AS build
ARG SERVICE
WORKDIR /src
ENV CGO_ENABLED=0

# Module files first, so dependency downloads are cached between code changes.
COPY go.work ./
COPY pkg/config/go.mod pkg/config/
COPY pkg/events/go.mod pkg/events/
COPY pkg/livestate/go.mod pkg/livestate/
COPY services/ingestion-api/go.mod services/ingestion-api/go.sum* services/ingestion-api/
COPY services/consumers/go.mod services/consumers/go.sum* services/consumers/
COPY services/web-server/go.mod services/web-server/go.sum* services/web-server/
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY pkg/ pkg/
COPY services/ services/
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/app ./services/${SERVICE}/cmd

FROM alpine:3.22
RUN adduser -D -u 10001 app
USER app
COPY --from=build /out/app /usr/local/bin/app
ENTRYPOINT ["/usr/local/bin/app"]
