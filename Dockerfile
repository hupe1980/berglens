# berglens's container image: the release workflow's static musl binary on a distroless base. No
# shell, no package manager, no libc to patch.
#
# The binary is built outside this file: the image ships the same bytes as the published tarballs
# (verifiable against their .sha256), and nothing here executes, so buildx produces both
# architectures without emulation. Locally: `just image`.

FROM gcr.io/distroless/static-debian12:nonroot

# `amd64` or `arm64`, set by buildx per platform.
ARG TARGETARCH
COPY dist/berglens-${TARGETARCH} /usr/local/bin/berglens

USER nonroot:nonroot

# Mount berglens.toml (and models/, contracts/, products/) here; it is read when present.
WORKDIR /etc/berglens

# HTTP, UI and MCP · Arrow Flight SQL · Prometheus /metrics — each as configured.
EXPOSE 7070 32010 9464

# On any address other than loopback, serve requires an identity mode: set BERGLENS_IDENTITY (or
# [identity] in berglens.toml). Behind a proxy or under a service name, also set BERGLENS_PUBLIC_URL
# or BERGLENS_ALLOWED_HOSTS: a request for a host this server does not know is refused.
ENV BERGLENS_LISTEN=0.0.0.0:7070

ENTRYPOINT ["/usr/local/bin/berglens"]
CMD ["serve"]

LABEL org.opencontainers.image.title="berglens" \
      org.opencontainers.image.description="A read-only lens onto Apache Iceberg: governed SQL, metrics, contracts and MCP" \
      org.opencontainers.image.source="https://github.com/hupe1980/berglens" \
      org.opencontainers.image.licenses="Apache-2.0 OR MIT"
