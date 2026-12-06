# Transfer image: carries the repo as a git bundle into the air-gapped side.
# Nothing in here runs the pipelines — the standalone Jenkins host does that.
# Build with ./make-transfer.sh (it creates the bundle first).
FROM docker.io/library/busybox:1.36
COPY kafka-connect-pipelines.bundle /opt/kafka-connect-pipelines.bundle
CMD ["ls", "-l", "/opt/kafka-connect-pipelines.bundle"]
