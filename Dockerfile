FROM golang:1.27.4-alpine AS go-deps
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

FROM golang:1.27.4-alpine AS build-reporting
RUN --mount=type=bind,target=/src --mount=type=tmpfs,target=/tmp \
    cd /src && CGO_ENABLED=0 GOCACHE=/tmp/cache GOMODCACHE=/tmp/modules \
    go build -mod=readonly -trimpath -o /reporting ./cmd/reporting

FROM go-deps AS build
COPY cmd/generator ./cmd/generator
COPY cmd/generator-service ./cmd/generator-service
COPY internal/generator ./internal/generator
COPY internal/postgres ./internal/postgres
COPY proto ./proto

FROM build AS build-generator
RUN CGO_ENABLED=0 go build -trimpath -o /tmp/generator ./cmd/generator

FROM build AS build-generator-service
RUN CGO_ENABLED=0 go build -trimpath -o /tmp/generator-service ./cmd/generator-service

FROM build AS build-mediation
COPY cmd/mediation ./cmd/mediation
COPY internal/mediation ./internal/mediation
RUN CGO_ENABLED=0 go build -trimpath -o /tmp/mediation ./cmd/mediation

FROM postgres:19.0 AS reference-test
COPY --from=golang:1.27.4 /usr/local/go /usr/local/go
COPY --from=go-deps --chown=postgres:postgres /go/pkg/mod /tmp/go/pkg/mod
ENV PATH="/usr/local/go/bin:${PATH}" CGO_ENABLED=0 GOCACHE=/tmp/go-build GOPATH=/tmp/go GOPROXY=off
WORKDIR /app
COPY --from=go-deps /app/go.mod /app/go.sum ./
USER postgres
RUN go mod verify
ENTRYPOINT ["/bin/sh", "-ec"]

FROM alpine:3.24 AS reporting
COPY --from=build-reporting /reporting /app/reporting
USER 65532:65532
ENTRYPOINT ["/app/reporting"]

FROM alpine:3.24 AS runtime
WORKDIR /app
COPY data/subscribers.csv ./data/subscribers.csv

FROM runtime AS generator-service
COPY --from=build-generator-service /tmp/generator-service ./generator-service
ENTRYPOINT ["/app/generator-service"]

FROM runtime AS mediation
COPY --from=build-mediation /tmp/mediation ./mediation
ENTRYPOINT ["/app/mediation"]

FROM runtime AS generator
COPY --from=build-generator /tmp/generator ./generator
ENTRYPOINT ["/app/generator"]
