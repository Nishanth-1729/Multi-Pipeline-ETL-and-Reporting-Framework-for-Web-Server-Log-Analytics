#!/usr/bin/env bash
# Stops YARN and HDFS daemons (MongoDB is left running unless --all is given).
[ -f /etc/profile.d/bigdata.sh ] && . /etc/profile.d/bigdata.sh
mapred --daemon stop historyserver
yarn --daemon stop nodemanager
yarn --daemon stop resourcemanager
hdfs --daemon stop datanode
hdfs --daemon stop namenode
if [ "${1:-}" = "--all" ]; then
  sudo systemctl stop mongod 2>/dev/null || sudo pkill -x mongod
fi
jps
