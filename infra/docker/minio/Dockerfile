# MinIO built from source (see ADR 0012).
#
# MinIO no longer publishes pullable community images (Docker Hub and Quay
# both refuse anonymous pulls), so we compile the same pinned release the
# stack was designed against. Local development only; never deployed.

# --- Build stage -------------------------------------------------------------
FROM golang:1.23-alpine AS build

ARG MINIO_RELEASE=RELEASE.2024-10-13T13-34-11Z

RUN apk add --no-cache git

# Static binary so the runtime image needs no libc compatibility layer.
ENV CGO_ENABLED=0
RUN git clone --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio.git /src
WORKDIR /src
RUN go build -trimpath -ldflags "-s -w" -o /out/minio .

# --- Runtime stage -----------------------------------------------------------
FROM alpine:3.20

# curl is used by the docker-compose healthcheck.
RUN apk add --no-cache ca-certificates curl

COPY --from=build /out/minio /usr/bin/minio

EXPOSE 9000 9001
VOLUME ["/data"]

ENTRYPOINT ["/usr/bin/minio"]
