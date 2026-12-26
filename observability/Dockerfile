# Add an HTTP probe to the shell-free Collector image.
FROM busybox:1.37.0-musl AS probe
FROM otel/opentelemetry-collector-contrib:0.123.0
COPY --from=probe /bin/busybox /bin/busybox
