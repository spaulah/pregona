# Static musl build in a distroless image. Entrypoint: `pregona watch`.
#
#   docker build -t pregona .
#   docker run -d --name pregona \
#     -v "$PWD/pipes:/data/pipes:ro" -v pregona-state:/data/state \
#     --env-file pregona.env --stop-timeout 60 pregona
#
# --stop-timeout gives an in-flight post time to finish on `docker stop`.

FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p pregona \
 && mkdir -p /out/state \
 && cp target/release/pregona /out/pregona

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/pregona /usr/local/bin/pregona
COPY --from=build --chown=nonroot:nonroot /out/state /data/state
WORKDIR /data
ENV PREGONA_DB=/data/state/state.db
VOLUME ["/data/state"]
ENTRYPOINT ["/usr/local/bin/pregona", "watch"]
