# The bridge as one static binary, on a base with no shell or package manager. It writes only to /data, and only when
# told to, so the container can run with a read-only root filesystem and no capabilities
# (deploy/systemd/event-bridge.service).
#
# The base images are pinned by the digests of their multi-arch indexes, which Dependabot updates.

FROM docker.io/library/rust:1.100-alpine@sha256:1906bb6dd3d6de828a5b0707f06fb35c1f1de4e79c3bceb0193df54e7caa6d32 AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked
# For a volume, which takes over the owner below. Made here: the final image has no shell to do it.
RUN mkdir /data

FROM gcr.io/distroless/static-debian13@sha256:4c2cd1dee442c9a99924a378c7c126fac8fef14771579ef567c3f2bdd7a5122a
COPY --from=build /src/target/release/event-bridge /event-bridge
COPY --from=build --chown=1000:1000 /data /data
USER 1000:1000
# What `/health` reports. Set here and not in the first stage, where a new commit would compile everything again.
ARG BRIDGE_COMMIT=unknown
ENV BRIDGE_COMMIT=$BRIDGE_COMMIT
EXPOSE 8080
# Podman leaves this out of the image unless it is built with `--format docker`. The systemd unit sets its own.
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s CMD ["/event-bridge", "health"]
ENTRYPOINT ["/event-bridge"]
