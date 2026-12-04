FROM golang:1.27.4-alpine AS build
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/generator ./cmd/generator
COPY internal/generator ./internal/generator
RUN CGO_ENABLED=0 go build -trimpath -o /tmp/generator ./cmd/generator

FROM alpine:3.24
WORKDIR /app
COPY --from=build /tmp/generator ./generator
COPY data/subscribers.csv ./data/subscribers.csv
ENTRYPOINT ["/app/generator"]
