# syntax=docker/dockerfile:1
# CORP_CA_B64 carries the workstation's TLS interception root into the build, so
# Go and Bun can verify the certificates their module and package fetches
# receive. It is empty on an untampered network.
ARG CORP_CA_B64=""

FROM golang:1.27-bookworm AS build
ARG CORP_CA_B64
RUN if [ -n "${CORP_CA_B64}" ]; then \
      printf '%s' "${CORP_CA_B64}" | base64 -d > /usr/local/share/ca-certificates/corp.crt; \
      chmod 644 /usr/local/share/ca-certificates/corp.crt; \
      cat /usr/local/share/ca-certificates/corp.crt >> /etc/ssl/certs/ca-certificates.crt; \
    fi
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/minion ./cmd/minion

# The agent runs repository checks in its own workspace, so the image carries
# the Go toolchain, Git, and OMP.
FROM golang:1.27-bookworm
ARG CORP_CA_B64
RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates openssh-client jq \
 && rm -rf /var/lib/apt/lists/* \
 && if [ -n "${CORP_CA_B64}" ]; then \
      printf '%s' "${CORP_CA_B64}" | base64 -d > /usr/local/share/ca-certificates/corp.crt; \
      chmod 644 /usr/local/share/ca-certificates/corp.crt; \
      cat /usr/local/share/ca-certificates/corp.crt >> /etc/ssl/certs/ca-certificates.crt; \
    fi
COPY --from=oven/bun:1.4.5 /usr/local/bin/bun /usr/local/bin/bun
ENV HOME=/root \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    NODE_EXTRA_CA_CERTS=/etc/ssl/certs/ca-certificates.crt \
    PATH=/usr/local/go/bin:/root/.bun/bin:/usr/local/bin:/usr/bin:/bin
RUN bun install -g @oh-my-pi/pi-coding-agent@19.1.1
COPY --from=build /out/minion /usr/local/bin/minion
WORKDIR /var/lib/minion
CMD ["/usr/local/bin/minion", "actor"]
