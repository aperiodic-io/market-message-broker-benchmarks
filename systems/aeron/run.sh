#!/bin/sh
# Start an Aeron 1.44.1 media driver: `archive` (an archiving media driver: aeron-0 records,
# aeron-1 and aeron-2 replicate) or `driver` (the benchmark client's own media driver).
# Shared threading with Aeron's default back-off idle strategy (spin, yield, then park), and no
# fsync of archive files (aeron.archive.file.sync.level=0, the default).
set -e
host=${HOSTNAME:?}
common="-Daeron.dir=/dev/shm/aeron -Daeron.dir.delete.on.start=true -Daeron.threading.mode=SHARED
  -Daeron.term.buffer.length=16777216 -Daeron.publication.unblock.timeout=30000000000"
opens="--add-opens java.base/jdk.internal.misc=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED
  --add-opens java.base/java.util.zip=ALL-UNNAMED"
jvm="-Xms256m -Xmx${HEAP:-768m} -XX:+UseParallelGC -XX:+UseTransparentHugePages"
case "$1" in
  archive)
    exec java $opens $jvm $common \
      -Daeron.archive.dir=/data/archive -Daeron.archive.id="${ARCHIVE_ID:-0}" \
      -Daeron.archive.threading.mode=SHARED \
      -Daeron.archive.control.channel="aeron:udp?endpoint=$host:8010" \
      -Daeron.archive.replication.channel="aeron:udp?endpoint=$host:0" \
      -Daeron.archive.recording.events.enabled=false \
      -Daeron.archive.segment.file.length=268435456 \
      -cp /opt/aeron/aeron-all-1.44.1.jar io.aeron.archive.ArchivingMediaDriver ;;
  driver)
    exec java $opens $jvm $common -cp /opt/aeron/aeron-all-1.44.1.jar io.aeron.driver.MediaDriver ;;
esac
