FROM gcr.io/distroless/cc-debian13
COPY ducktape /ducktape
USER 65532:65532
ENTRYPOINT ["/ducktape"]
