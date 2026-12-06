FROM golang:alpine AS build
ENV GOTOOLCHAIN=auto
WORKDIR /src

COPY api api
COPY client client
COPY pkg pkg
COPY server server
COPY etcdctl etcdctl

# Use 4 MiB WAL segments so etcd exercises WAL rotation and power-loss WAL repair
# cleanly inside Savescum's 128 MiB crash-modeled ext4 volumes.
RUN find /src/client -type l -delete \
    && sed -i 's/64 \* 1000 \* 1000/4 * 1024 * 1024/' server/storage/wal/wal.go \
    && cd /src/server && CGO_ENABLED=0 go build -o /out/etcd . \
    && cd /src/etcdctl && CGO_ENABLED=0 go build -o /out/etcdctl .

FROM alpine:3.21
COPY --from=build /out/etcd /usr/local/bin/etcd
COPY --from=build /out/etcdctl /usr/local/bin/etcdctl
ENTRYPOINT ["/usr/local/bin/etcd"]
