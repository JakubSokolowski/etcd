FROM golang:1.21-alpine AS build
RUN apk add --no-cache git
WORKDIR /src
RUN git clone --depth 1 --branch v3.5.0 https://github.com/etcd-io/etcd.git . \
    && sed -i 's/64 \* 1000 \* 1000/4 * 1024 * 1024/' server/wal/wal.go \
    && cd /src/server && CGO_ENABLED=0 go build -o /out/etcd . \
    && cd /src/etcdctl && CGO_ENABLED=0 go build -o /out/etcdctl .

FROM alpine:3.21
COPY --from=build /out/etcd /usr/local/bin/etcd
COPY --from=build /out/etcdctl /usr/local/bin/etcdctl
ENTRYPOINT ["/usr/local/bin/etcd"]
