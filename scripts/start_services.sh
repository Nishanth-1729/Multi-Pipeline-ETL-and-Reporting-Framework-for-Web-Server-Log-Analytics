#!/usr/bin/env bash
# Starts HDFS, YARN and MongoDB (no SSH needed: each Hadoop daemon is started directly).
set -u
[ -f /etc/profile.d/bigdata.sh ] && . /etc/profile.d/bigdata.sh

running() { jps 2>/dev/null | awk '{print $2}' | grep -qx "$1"; }

for d in namenode datanode; do
  cls=$( [ $d = namenode ] && echo NameNode || echo DataNode )
  if running "$cls"; then echo "$cls already running"; else setsid hdfs --daemon start $d < /dev/null && echo "started $cls"; fi
done
for d in resourcemanager nodemanager; do
  cls=$( [ $d = resourcemanager ] && echo ResourceManager || echo NodeManager )
  if running "$cls"; then echo "$cls already running"; else setsid yarn --daemon start $d < /dev/null && echo "started $cls"; fi
done

# JobHistory server: Pig and Hive query it for job statistics after every MapReduce job
# (without it each job waits on connection retries).
if running JobHistoryServer; then echo "JobHistoryServer already running"; else setsid mapred --daemon start historyserver < /dev/null && echo "started JobHistoryServer"; fi

if pgrep -x mongod >/dev/null; then
  echo "mongod already running"
else
  sudo systemctl start mongod 2>/dev/null || sudo mongod --config /etc/mongod.conf --fork
fi

echo "Waiting for HDFS to leave safe mode ..."
hdfs dfsadmin -safemode wait >/dev/null 2>&1 || true
jps
