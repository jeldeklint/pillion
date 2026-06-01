# pillion needs cgo + libpcap (gopacket/pcap), so this is a cgo build, not a
# static scratch image.

FROM golang:1.22-bookworm AS build
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends libpcap-dev \
    && rm -rf /var/lib/apt/lists/*
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/pillion .

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends libpcap0.8 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/pillion /usr/local/bin/pillion
ENTRYPOINT ["/usr/local/bin/pillion"]
