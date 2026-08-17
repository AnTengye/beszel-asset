# syntax=docker/dockerfile:1.7

ARG GO_IMAGE=golang:1.26-alpine@sha256:3889b425f035be855a72fb4755265311293b6d414521f0a519d819df32222d83
ARG RUNTIME_IMAGE=alpine:3.22@sha256:14358309a308569c32bdc37e2e0e9694be33a9d99e68afb0f5ff33cc1f695dce

FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/asset-server ./cmd/asset-server

FROM ${RUNTIME_IMAGE}

RUN apk add --no-cache ca-certificates tzdata wget \
    && addgroup -S asset \
    && adduser -S -D -H -s /sbin/nologin -G asset asset

COPY --from=build /out/asset-server /usr/local/bin/asset-server

RUN chmod 0755 /usr/local/bin/asset-server \
    && mkdir -p /data \
    && chown asset:asset /data

USER asset:asset
EXPOSE 8091
ENTRYPOINT ["/usr/local/bin/asset-server"]
