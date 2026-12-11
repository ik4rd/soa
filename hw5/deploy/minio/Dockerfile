FROM golang:1.26.4-alpine3.23 AS build
RUN apk add --no-cache git
RUN git clone --depth 1 --branch RELEASE.2025-10-15T17-29-55Z https://github.com/minio/minio.git /src
WORKDIR /src
RUN CGO_ENABLED=0 go build -trimpath -o /minio .

FROM alpine:3.23.3
RUN apk add --no-cache ca-certificates curl
COPY --from=build /minio /usr/bin/minio
ENTRYPOINT ["minio"]
