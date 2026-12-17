ARG GO_VERSION=latest
ARG BASE_IMAGE=alpine:latest

FROM golang:${GO_VERSION} AS builder
ARG GOPROXY=https://proxy.golang.org,direct

WORKDIR /app

COPY go.mod go.sum ../
COPY third_party/prometheusreceiver/go.mod third_party/prometheusreceiver/go.sum /third_party/prometheusreceiver/
ENV GOPROXY=${GOPROXY}
RUN go mod download

COPY .. ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -buildvcs=false -o /otelbench ./cmd/otelbench

FROM ${BASE_IMAGE}
RUN apk --no-cache add ca-certificates

# Some dependencies that otelbench promrw launches with os.Exec:
COPY --from=victoriametrics/vmagent /vmagent-prod /bin/vmagent
COPY --from=prom/prometheus /bin/prometheus /bin/promtool
COPY --from=quay.io/prometheus/node-exporter /bin/node_exporter /bin/node_exporter

COPY --from=builder /otelbench /bin/otelbench

ENTRYPOINT ["/bin/otelbench"]
