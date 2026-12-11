# Binaries are cross-compiled on the host (see Makefile) to keep image builds fast.
FROM gcr.io/distroless/static-debian13:nonroot
ARG TARGETARCH
COPY bin/vm-thanos-bridge-linux-${TARGETARCH} /bin/vm-thanos-bridge
USER 65532:65532
ENTRYPOINT ["/bin/vm-thanos-bridge"]
