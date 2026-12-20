#!/usr/bin/env bash
# 单节点 KRaft 模式 Kafka 的启停脚本（podman 版，macOS 已验证）。
# 用法：
#   ./deploy/kafka.sh start    启动（首次会建数据卷）
#   ./deploy/kafka.sh stop     停止并删除容器（保留数据卷）
#   ./deploy/kafka.sh status   查看容器状态
#   ./deploy/kafka.sh logs     跟踪 broker 日志
#   ./deploy/kafka.sh cli ...  在容器内执行 Kafka 自带脚本，例如 ./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:9092 --list
#   ./deploy/kafka.sh clean    删除容器和数据卷（数据全部丢失）
set -euo pipefail

IMAGE="${KAFKA_IMAGE:-docker.io/apache/kafka:3.9.1}"
NAME="${KAFKA_CONTAINER:-kafka}"
VOLUME="${KAFKA_VOLUME:-kafka-data}"
PORT="${KAFKA_PORT:-9092}"
BOOTSTRAP="localhost:${PORT}"

# Kafka 官方镜像的脚本目录
KAFKA_BIN=/opt/kafka/bin

wait_ready() {
  echo -n "等待 broker 就绪"
  for _ in $(seq 1 60); do
    if podman exec "$NAME" "$KAFKA_BIN/kafka-topics.sh" \
      --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
      echo " （就绪，bootstrap-server=${BOOTSTRAP}）"
      return 0
    fi
    echo -n "."
    sleep 2
  done
  echo
  echo "broker 未在 120s 内就绪，查看日志：./deploy/kafka.sh logs" >&2
  return 1
}

start() {
  podman volume exists "$VOLUME" >/dev/null 2>&1 || podman volume create "$VOLUME" >/dev/null

  if podman container exists "$NAME" >/dev/null 2>&1; then
    if [ "$(podman inspect -f '{{.State.Status}}' "$NAME")" = "running" ]; then
      echo "容器 $NAME 已在运行"
      wait_ready
      return
    fi
    echo "启动已有容器 $NAME"
    podman start "$NAME" >/dev/null
  else
    echo "创建容器 ${NAME}（镜像 ${IMAGE}）"
    # 单节点同时承担 broker + controller（KRaft，无 ZooKeeper）
    podman run -d --name "$NAME" \
      -p "${PORT}:9092" \
      -v "${VOLUME}:/var/lib/kafka/data:Z" \
      -e KAFKA_NODE_ID=1 \
      -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
      -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://localhost:${PORT}" \
      -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
      -e KAFKA_LOG_DIRS=/var/lib/kafka/data \
      -e KAFKA_NUM_PARTITIONS=3 \
      -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
      -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
      -e KAFKA_LOG_RETENTION_HOURS=168 \
      "$IMAGE" >/dev/null
  fi

  wait_ready
  echo "提示：数据目录在 podman 卷 $VOLUME 中，可在容器内 /var/lib/kafka/data 观察日志分段文件。"
}

stop() {
  podman rm -f "$NAME" >/dev/null 2>&1 || true
  echo "已停止并删除容器 ${NAME}（数据卷 ${VOLUME} 保留）"
}

status() {
  podman ps -a --filter "name=^${NAME}$" \
    --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
}

logs() {
  podman logs -f "$NAME"
}

cli() {
  podman exec -it "$NAME" "$KAFKA_BIN/$1" "${@:2}"
}

clean() {
  podman rm -f "$NAME" >/dev/null 2>&1 || true
  podman volume rm -f "$VOLUME" >/dev/null 2>&1 || true
  echo "已删除容器 ${NAME} 与数据卷 ${VOLUME}"
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  logs) logs ;;
  cli)
    shift
    cli "$@"
    ;;
  clean) clean ;;
  *)
    sed -n '2,10p' "$0"
    exit 1
    ;;
esac
