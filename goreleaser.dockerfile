FROM gcr.io/distroless/cc-debian13
COPY ducktape /ducktape
# Run as the distroless nonroot user (numeric UID:GID 65532 for Kubernetes runAsNonRoot).
USER 65532:65532
ENTRYPOINT ["/ducktape"]
