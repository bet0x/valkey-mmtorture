# Lab image of the jepsen and wan modes (mmtorture.py image). The binaries come from a host build of a Valkey source
# tree, so BASE must have the glibc of the host. iptables and iproute2 (tc) cut and delay the links between the nodes
# inside each container (--cap-add NET_ADMIN). clock_skew.so is the clock skew shim of the test suite
# (tests/helpers/clock_skew.c); the jepsen mode loads it with LD_PRELOAD.
ARG BASE=ubuntu:26.04
FROM ${BASE}
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends iptables iproute2 procps \
    && rm -rf /var/lib/apt/lists/* && mkdir -p /data
ARG VALKEY_REV=unknown
LABEL org.opencontainers.image.title="valkey-mmtorture-lab" org.opencontainers.image.revision="${VALKEY_REV}"
COPY valkey-server valkey-cli /usr/local/bin/
COPY clock_skew.so /usr/local/lib/clock_skew.so
ENV VALKEY_REV=${VALKEY_REV}
WORKDIR /data
EXPOSE 6379
CMD ["valkey-server"]
