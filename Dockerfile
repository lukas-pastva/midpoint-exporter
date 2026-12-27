# The build stage runs on the build machine's own architecture and cross-compiles, so a
# multi-platform build needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /midpoint-exporter .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /midpoint-exporter /midpoint-exporter
EXPOSE 9740
USER 65532:65532
ENTRYPOINT ["/midpoint-exporter"]
