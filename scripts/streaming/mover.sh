#!/bin/bash
# mover.sh - Transport layer (runs in the Cloudera VM)
# Moves each new snapshot from the Windows shared folder into the HDFS landing folder watched by
# Spark Streaming. put -> tmp, then an atomic HDFS rename into landing, so Spark never reads a
# partially written file. Processed files are moved aside so nothing is ingested twice.
SRC=/media/sf_aqi_project/stream/incoming
DONE=/media/sf_aqi_project/stream/processed
TMP=/user/cloudera/aqi/stream/tmp
LAND=/user/cloudera/aqi/stream/landing
hdfs dfs -mkdir -p $TMP $LAND
sudo mkdir -p $SRC $DONE
echo "Watching $SRC every 10 s ... (Ctrl+C to stop)"
while true; do
  for f in $(sudo ls $SRC 2>/dev/null | grep '^live_.*\.csv$'); do
    if sudo cat "$SRC/$f" | hdfs dfs -put -f - $TMP/$f && hdfs dfs -mv $TMP/$f $LAND/$f; then
      sudo mv "$SRC/$f" "$DONE/$f"
      echo "$(date +%H:%M:%S)  ingested $f  ($(hdfs dfs -cat $LAND/$f | wc -l) lines) -> HDFS landing"
    fi
  done
  sleep 10
done
