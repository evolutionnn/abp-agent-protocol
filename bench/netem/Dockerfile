# Benchmark image: the ABP agents, the HTTP baseline servers and abpbench, plus the
# tools to emulate a network (tc-netem) and check it (ping, iperf3).
# Build from the repository root (docker-compose.yml does this):
#
#   docker build -f bench/netem/Dockerfile -t abp-bench .

FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Static binaries, so the runtime image needs no Go toolchain.
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./agents/cmd/... ./baseline/cmd/... ./bench/cmd/...

FROM alpine:3.20
RUN apk add --no-cache iproute2 iperf3
COPY --from=build /out/ /usr/local/bin/
COPY bench/netem/netem.sh /usr/local/bin/netem.sh
RUN chmod +x /usr/local/bin/netem.sh
# The containers idle; link.sh and the harness start servers and clients
# with docker exec, one configuration at a time.
CMD ["sleep", "infinity"]
