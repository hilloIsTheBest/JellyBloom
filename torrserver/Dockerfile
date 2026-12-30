# TorrServer MatriX.144.1 with one fix to its torrent library. Without it, a
# failed read right after a seek can keep the library locked and freeze every
# stream. reader-lock.patch includes the test that shows it.
FROM golang:1.24-alpine AS build
ENV GOTOOLCHAIN=go1.25.7 CGO_ENABLED=0
ARG SOURCE_REV=309a5917c12764c82791b555fb61a60f8e2fee44
RUN apk add --no-cache git
WORKDIR /src
ADD https://github.com/YouROK/TorrServer/archive/${SOURCE_REV}.tar.gz /tmp/source.tar.gz
RUN tar -xzf /tmp/source.tar.gz --strip-components=1
COPY reader-lock.patch /tmp/
WORKDIR /src/server
RUN go mod download \
    && cp -r "$(go list -m -f '{{.Dir}}' github.com/anacrolix/torrent)" /src/torrent \
    && chmod -R u+w /src/torrent \
    && cd /src/torrent && git apply --verbose /tmp/reader-lock.patch \
    && go test -ldflags=-checklinkname=0 -run TestMovedReader . \
    && cd /src/server && go mod edit -replace github.com/anacrolix/torrent=/src/torrent
RUN go build -trimpath -ldflags "-s -w -checklinkname=0 -X server/version.Version=MatriX.144.1-lock1" -o /out/torrserver ./cmd

FROM ghcr.io/yourok/torrserver:MatriX.144.1
COPY --from=build /out/torrserver /usr/bin/torrserver
COPY guard.sh /guard.sh
ENTRYPOINT ["/bin/sh", "/guard.sh"]
