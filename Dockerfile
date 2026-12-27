FROM rust:1.96-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY doplarr/ doplarr/
COPY radarr_api/ radarr_api/
COPY sonarr_api/ sonarr_api/
COPY seerr_api/ seerr_api/
COPY sportarr_api/ sportarr_api/
RUN cargo build --locked --release -p doplarr

FROM debian:bookworm-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /src/target/release/doplarr /usr/local/bin/
CMD ["doplarr", "/config.toml"]
