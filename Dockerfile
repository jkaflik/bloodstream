# syntax=docker/dockerfile:1

FROM ubuntu:24.04 AS build-base

ARG TARGETARCH
ARG BLOOD_VERSION=0.0.28
ARG BLOOD_SHA256_AMD64=6722f48ec0407017595c0539682077132385607710f1657e3766884a6483365b
ARG BLOOD_SHA256_ARM64=657610f36a2c0b04148a651f2f1308f58ef304e11f2991a4b7e0ad2207db1bce

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
      clang \
      curl \
      git \
      lld \
      pkg-config \
    && rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) host="linux-x86_64"; sha="${BLOOD_SHA256_AMD64}" ;; \
      arm64) host="linux-arm64"; sha="${BLOOD_SHA256_ARM64}" ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    archive="blood-${BLOOD_VERSION}-${host}.tar.gz"; \
    curl -fsSL "https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}/${archive}" -o "/tmp/${archive}"; \
    echo "${sha}  /tmp/${archive}" | sha256sum -c -; \
    mkdir -p /opt/blood; \
    tar -xzf "/tmp/${archive}" -C /opt/blood; \
    rm -f "/tmp/${archive}"

ENV PATH="/opt/blood:${PATH}"

WORKDIR /src

COPY workspace.blood package.lock ./
COPY packages ./packages
COPY apps ./apps
COPY tools ./tools

RUN mkdir -p /out && \
    blood pkg fetch && \
    blood check

FROM build-base AS build-otel
ARG TARGETARCH
# Target portable baseline ISA: ARMv8.0 (`generic`, works on Cortex-A72/RPi4 as well
# as Cortex-A76/RPi5/Neoverse) and `x86-64-v2` on amd64.
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) cpu="x86-64-v2" ;; \
      arm64) cpu="generic" ;; \
      *) cpu="generic" ;; \
    esac; \
    BLOOD_CPU="${cpu}" blood build bloodstream_otel.main --release --lto thin -o /out/bloodstream-otel

FROM build-base AS build-prw
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) cpu="x86-64-v2" ;; \
      arm64) cpu="generic" ;; \
      *) cpu="generic" ;; \
    esac; \
    BLOOD_CPU="${cpu}" blood build bloodstream.main --release --lto thin -o /out/bloodstream-prw

FROM build-base AS build-metrics
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) cpu="x86-64-v2" ;; \
      arm64) cpu="generic" ;; \
      *) cpu="generic" ;; \
    esac; \
    BLOOD_CPU="${cpu}" blood build bloodstream_metrics.main --release --lto thin -o /out/bloodstream-metrics

FROM build-base AS build-scraper
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) cpu="x86-64-v2" ;; \
      arm64) cpu="generic" ;; \
      *) cpu="generic" ;; \
    esac; \
    BLOOD_CPU="${cpu}" blood build bloodstream_scraper.main --release --lto thin -o /out/bloodstream-scraper

FROM ubuntu:24.04 AS otel

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ENV MALLOC_ARENA_MAX=2

COPY --from=build-otel /out/bloodstream-otel /usr/local/bin/bloodstream-otel

EXPOSE 4318

ENTRYPOINT ["/usr/local/bin/bloodstream-otel"]

FROM ubuntu:24.04 AS prw

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Keep glibc per-thread malloc arenas bounded so freed batch memory returns
# cleanly to the OS under concurrent worker load.
ENV MALLOC_ARENA_MAX=2

COPY --from=build-prw /out/bloodstream-prw /usr/local/bin/bloodstream-prw
RUN ln -s /usr/local/bin/bloodstream-prw /usr/local/bin/bloodstream

USER 65532:65532

EXPOSE 9090

ENTRYPOINT ["/usr/local/bin/bloodstream-prw"]

FROM ubuntu:24.04 AS metrics

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ENV MALLOC_ARENA_MAX=2

RUN mkdir -p /var/lib/bloodstream-metrics && chown 65532:65532 /var/lib/bloodstream-metrics

COPY --from=build-metrics /out/bloodstream-metrics /usr/local/bin/bloodstream-metrics

USER 65532:65532

EXPOSE 4317 4318

ENTRYPOINT ["/usr/local/bin/bloodstream-metrics"]

FROM ubuntu:24.04 AS scraper

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ENV MALLOC_ARENA_MAX=2

COPY --from=build-scraper /out/bloodstream-scraper /usr/local/bin/bloodstream-scraper

USER 65532:65532

EXPOSE 9091

ENTRYPOINT ["/usr/local/bin/bloodstream-scraper"]
