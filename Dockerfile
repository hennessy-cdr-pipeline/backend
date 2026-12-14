FROM golang:1.27.4-alpine AS build
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/generator ./cmd/generator
COPY cmd/generator-service ./cmd/generator-service
COPY internal/generator ./internal/generator
COPY proto ./proto

FROM build AS build-generator
RUN CGO_ENABLED=0 go build -trimpath -o /tmp/generator ./cmd/generator

FROM build AS build-generator-service
RUN CGO_ENABLED=0 go build -trimpath -o /tmp/generator-service ./cmd/generator-service

FROM alpine:3.24 AS runtime
WORKDIR /app
COPY data/subscribers.csv ./data/subscribers.csv

FROM runtime AS generator-service
COPY --from=build-generator-service /tmp/generator-service ./generator-service
ENTRYPOINT ["/app/generator-service"]

FROM runtime AS generator
COPY --from=build-generator /tmp/generator ./generator
ENTRYPOINT ["/app/generator"]
