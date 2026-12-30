FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod *.go ./
RUN go test ./... && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/torrserver-range-cache .

FROM scratch
COPY --from=build /out/torrserver-range-cache /torrserver-range-cache
USER 1000:1000
ENTRYPOINT ["/torrserver-range-cache"]
