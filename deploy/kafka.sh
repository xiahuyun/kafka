#!/usr/bin/env bash
# 3 节点 KRaft 集群（podman 版，macOS 已验证）。
#
# 拓扑：kafka-1/2/3 每个节点都同时是 broker + controller，controller quorum 由 3 个节点组成。
# 每个 broker 两个 listener：INTERNAL（节点间通信，容器网络内 19092）与 EXTERNAL（宿主机访问）。
# 宿主机端口：kafka-1→19092，kafka-2→19094，kafka-3→19095。
# 另外每个节点都开了 JMX（容器内 localhost:9999，不映射到宿主机），
# 用 kafka-run-class.sh kafka.tools.JmxTool 在容器里直接读 LogEndOffset / HighWatermark / ISR 指标。
#
# 用法：
#   ./deploy/kafka.sh start              启动/补齐 3 个 broker
#   ./deploy/kafka.sh stop               停止并删除所有容器（保留数据卷）
#   ./deploy/kafka.sh status             查看 3 个容器状态
#   ./deploy/kafka.sh logs [1|2|3]       跟踪某个 broker 日志（默认 1）
#   ./deploy/kafka.sh cli ...            在 kafka-1 内执行 Kafka 自带脚本
#   ./deploy/kafka.sh brokers            打印 bootstrap-server 地址
#   ./deploy/kafka.sh stop-broker N      只停某个 broker（做 ISR/leader 故障实验）
#   ./deploy/kafka.sh start-broker N     把某个 broker 重新拉起来
#   ./deploy/kafka.sh clean              删除容器 + 数据卷（数据全部丢失）
set -euo pipefail

IMAGE="${KAFKA_IMAGE:-docker.io/apache/kafka:3.9.1}"
NETWORK="${KAFKA_NETWORK:-kafka-net}"
CLUSTER_ID="${KAFKA_CLUSTER_ID:-4L6g3nShT-eMCtK--X86sw}"
BROKERS=3
PORTS=(19092 19094 19095) # 与 kafka-1/2/3 一一对应（刻意避开 9092：podman 重建容器后旧转发可能失效）
# 请求处理线程数（阶段三 3.6 的对照实验用）：KAFKA_NUM_IO_THREADS=2 ./deploy/kafka.sh start
NUM_IO_THREADS="${KAFKA_NUM_IO_THREADS:-8}"

# Kafka 官方镜像的脚本目录
KAFKA_BIN=/opt/kafka/bin

name_of() { echo "kafka-$1"; }
port_of() { echo "${PORTS[$(( $1 - 1 ))]}"; }
volume_of() { echo "kafka-$1-data"; }

bootstrap() {
  local list=""
  for id in $(seq 1 "$BROKERS"); do
    list="${list:+$list,}localhost:$(port_of "$id")"
  done
  echo "$list"
}

ensure_network() {
  podman network exists "$NETWORK" >/dev/null 2>&1 || podman network create "$NETWORK" >/dev/null
}

create_broker() {
  local id=$1
  local name port volume
  name=$(name_of "$id")
  port=$(port_of "$id")
  volume=$(volume_of "$id")

  podman volume exists "$volume" >/dev/null 2>&1 || podman volume create "$volume" >/dev/null

  podman run -d --name "$name" --hostname "$name" --network "$NETWORK" \
    -p "${port}:9092" \
    -v "${volume}:/var/lib/kafka/data:Z" \
    -e CLUSTER_ID="$CLUSTER_ID" \
    -e KAFKA_NODE_ID="$id" \
    -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS="INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093" \
    -e KAFKA_ADVERTISED_LISTENERS="INTERNAL://${name}:19092,EXTERNAL://localhost:${port}" \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT" \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093" \
    -e KAFKA_LOG_DIRS=/var/lib/kafka/data \
    -e KAFKA_NUM_PARTITIONS=3 \
    -e KAFKA_NUM_IO_THREADS="$NUM_IO_THREADS" \
    -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 \
    -e KAFKA_MIN_INSYNC_REPLICAS=2 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 \
    -e KAFKA_OFFSETS_TOPIC_MIN_INSYNC_REPLICAS=2 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 \
    -e KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE=false \
    -e KAFKA_REPLICA_LAG_TIME_MAX_MS=5000 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_LOG_RETENTION_HOURS=168 \
    -e KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS=5000 \
    -e KAFKA_LOG_CLEANER_BACKOFF_MS=2000 \
    -e KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" \
    -e KAFKA_JMX_OPTS="-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.port=$((9100 + id)) -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Djava.rmi.server.hostname=localhost -Dcom.sun.management.jmxremote.rmi.port=$((9200 + id)) -Dcom.sun.management.jmxremote.local.only=false" \
    "$IMAGE" >/dev/null
  echo "已创建 ${name}（宿主机端口 ${port}）"
}

wait_ready() {
  local boot
  boot=$(bootstrap)
  echo -n "等待 3 个 broker 就绪"
  for _ in $(seq 1 60); do
    local count
    count=$(podman exec -e KAFKA_JMX_OPTS= kafka-1 "$KAFKA_BIN/kafka-broker-api-versions.sh" \
      --bootstrap-server "$boot" 2>/dev/null | grep -c "id:" || true)
    if [ "${count:-0}" -ge "$BROKERS" ]; then
      echo " （就绪，bootstrap-server=${boot}）"
      return 0
    fi
    echo -n "."
    sleep 2
  done
  echo
  echo "集群未在 120s 内就绪，排查：./deploy/kafka.sh logs 1" >&2
  return 1
}

start() {
  if podman container exists kafka >/dev/null 2>&1; then
    echo "检测到阶段一的单节点容器 kafka，它占用了 9092 端口。" >&2
    echo "先清理：podman rm -f kafka && podman volume rm -f kafka-data，然后重试。" >&2
    return 1
  fi

  ensure_network
  for id in $(seq 1 "$BROKERS"); do
    local name
    name=$(name_of "$id")
    if podman container exists "$name" >/dev/null 2>&1; then
      local state
      state=$(podman inspect -f '{{.State.Status}}' "$name")
      if [ "$state" != "running" ]; then
        podman start "$name" >/dev/null
        echo "已启动 ${name}"
      else
        echo "${name} 已在运行"
      fi
    else
      create_broker "$id"
    fi
  done

  wait_ready
  echo "bootstrap-server=$(bootstrap)"
}

stop() {
  for id in $(seq 1 "$BROKERS"); do
    podman rm -f "$(name_of "$id")" >/dev/null 2>&1 || true
  done
  echo "已停止并删除 3 个容器（数据卷保留）"
}

stop_broker() {
  local id=${1:-}
  [ -n "$id" ] || { echo "用法: ./deploy/kafka.sh stop-broker <1|2|3>" >&2; exit 1; }
  podman stop "$(name_of "$id")" >/dev/null
  echo "已停止 $(name_of "$id")"
}

start_broker() {
  local id=${1:-}
  [ -n "$id" ] || { echo "用法: ./deploy/kafka.sh start-broker <1|2|3>" >&2; exit 1; }
  podman start "$(name_of "$id")" >/dev/null
  echo "已启动 $(name_of "$id")"
  wait_ready
}

status() {
  podman ps -a --filter "name=kafka-[0-9]$" \
    --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
}

logs() {
  local id=${1:-1}
  podman logs -f "$(name_of "$id")"
}

cli() {
  # 容器里带着 KAFKA_JMX_OPTS，直接跑 kafka-run-class.sh 会再起一个 JMX agent 抢同一个端口，
  # 命令会以 BindException 失败，所以这里显式清空它。
  podman exec -it -e KAFKA_JMX_OPTS= "$(name_of "${KAFKA_SHELL_BROKER:-1}")" "$KAFKA_BIN/$1" "${@:2}"
}

clean() {
  for id in $(seq 1 "$BROKERS"); do
    podman rm -f "$(name_of "$id")" >/dev/null 2>&1 || true
    podman volume rm -f "$(volume_of "$id")" >/dev/null 2>&1 || true
  done
  echo "已删除 3 个容器与数据卷"
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  logs)
    shift
    logs "${1:-1}"
    ;;
  cli)
    shift
    cli "$@"
    ;;
  brokers) bootstrap ;;
  stop-broker)
    shift
    stop_broker "${1:-}"
    ;;
  start-broker)
    shift
    start_broker "${1:-}"
    ;;
  clean) clean ;;
  *)
    sed -n '2,20p' "$0"
    exit 1
    ;;
esac
