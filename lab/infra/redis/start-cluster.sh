#!/bin/sh
# 3 primaries and 3 replicas in one container, announced as 127.0.0.1 so that host processes can follow
# MOVED redirects. Same idea as StreamHub's own script, with lab ports and the read-only ACL user.
set -e

# redis-cli reads the password of the application account from here.
export REDISCLI_AUTH=streamhub
PORTS="17001 17002 17003 17004 17005 17006"

for port in $PORTS; do
  mkdir -p "/data/$port"
  redis-server --port "$port" --dir "/data/$port" \
    --cluster-enabled yes --cluster-config-file "nodes-$port.conf" --cluster-node-timeout 5000 \
    --cluster-announce-ip 127.0.0.1 \
    --aclfile /lab/users.acl --protected-mode no --masteruser default --masterauth streamhub \
    --appendonly yes --appendfsync everysec \
    --logfile "/data/$port/redis.log" --daemonize yes
done

for port in $PORTS; do
  until redis-cli -p "$port" ping >/dev/null 2>&1; do sleep 0.2; done
done

# Right after a restart the state is still "fail" although the nodes know each other, so look at the
# membership to decide whether the cluster has to be created.
if redis-cli -p 17001 cluster info | tr -d '\r' | grep -qx "cluster_known_nodes:1"; then
  nodes=""
  for port in $PORTS; do nodes="$nodes 127.0.0.1:$port"; done
  # shellcheck disable=SC2086
  redis-cli --cluster create $nodes --cluster-replicas 1 --cluster-yes
fi

exec tail -F /data/17001/redis.log
