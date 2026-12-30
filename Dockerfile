# pillion needs cgo + libpcap (gopacket/pcap). Alpine's libpcap-dev ships a
# static libpcap.a with no dbus dependency (Debian's has one and can't link
# statically), so the build stage links everything against musl and the runtime
# image is the binary plus CA roots on scratch. Build it on Cloud Build
# (`gcloud builds submit`), which runs on amd64 — the architecture Cloud Run
# uses — so no cross-arch handling is needed here.

FROM golang:1.27-alpine AS build
WORKDIR /src
RUN apk add --no-cache build-base libpcap-dev linux-headers
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# netgo: resolve names in Go rather than through musl's getaddrinfo.
RUN CGO_ENABLED=1 go build -trimpath -tags netgo \
    -ldflags='-s -w -linkmode external -extldflags "-static"' -o /out/pillion .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/pillion /usr/local/bin/pillion
ENTRYPOINT ["/usr/local/bin/pillion"]
