FROM node:22-slim

WORKDIR /app
RUN printf '{"name":"etcd-savescum-driver","private":true,"type":"module"}\n' > /app/package.json \
    && npm install --no-audit --no-fund @grpc/grpc-js@1.12.5 @grpc/proto-loader@0.7.13

COPY mvccpb.proto /app/mvccpb.proto
COPY etcd.proto /app/etcd.proto
COPY savescum.ts /app/savescum.ts
COPY driver.ts /app/driver.ts

ENTRYPOINT ["node", "--experimental-strip-types", "/app/driver.ts"]
