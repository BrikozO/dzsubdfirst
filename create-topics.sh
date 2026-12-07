#!/bin/sh
# Пересоздаёт входной топик transfers и выходные топики <префикс>.ledger, <префикс>.balances, <префикс>.duplicates.
#
# Запуск:  docker compose run --rm tools create-topics.sh <префикс>
#   например: docker compose run --rm tools create-topics.sh eos
#
# Переменные окружения:
#   BS     адреса брокеров (по умолчанию kafka-1:9092,kafka-2:9092,kafka-3:9092)
#   TOPIC  входной топик (по умолчанию transfers)
#
# Все топики: 6 партиций, фактор репликации 3, min.insync.replicas=2.
#   transfers, <p>.ledger, <p>.duplicates – cleanup.policy=delete, retention.ms=-1 (хранение бессрочно)
#   <p>.balances                           – cleanup.policy=compact (последнее значение по ключу)
set -eu

BS=${BS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}
TOPIC=${TOPIC:-transfers}
PREFIX=${1:-}
PARTITIONS=6
RF=3

if [ -z "$PREFIX" ] || [ "${PREFIX#-}" != "$PREFIX" ]; then
    echo "Использование: create-topics.sh <префикс выходных топиков>" >&2
    exit 2
fi

if command -v kafka-topics.sh >/dev/null 2>&1; then
    KBIN=""
else
    KBIN="${KAFKA_HOME:-/opt/kafka}/bin/"
fi
topics() { "${KBIN}kafka-topics.sh" --bootstrap-server "$BS" "$@"; }

echo "→ Жду готовности кластера Kafka"
i=0
until topics --list >/dev/null 2>&1; do
    i=$((i + 1))
    if [ "$i" -ge 60 ]; then
        echo "Кластер Kafka не отвечает" >&2
        exit 1
    fi
    sleep 2
done

ALL="$TOPIC $PREFIX.ledger $PREFIX.balances $PREFIX.duplicates"

echo "→ Удаляю старые топики"
existing=$(topics --list)
for t in $ALL; do
    if echo "$existing" | grep -qx "$t"; then
        topics --delete --topic "$t"
        echo "  удалён $t"
    fi
done
# Удаление асинхронно: ждём, пока топики пропадут из метаданных, иначе create вернёт TopicExistsException.
i=0
while :; do
    existing=$(topics --list)
    left=""
    for t in $ALL; do
        if echo "$existing" | grep -qx "$t"; then left="$left $t"; fi
    done
    [ -z "$left" ] && break
    i=$((i + 1))
    if [ "$i" -ge 60 ]; then
        echo "Топики не удалились:$left" >&2
        exit 1
    fi
    sleep 1
done

create() {
    name=$1
    shift
    topics --create --topic "$name" --partitions "$PARTITIONS" --replication-factor "$RF" \
        --config min.insync.replicas=2 "$@"
}

echo "→ Создаю топики"
create "$TOPIC"               --config cleanup.policy=delete  --config retention.ms=-1
create "$PREFIX.ledger"       --config cleanup.policy=delete  --config retention.ms=-1
create "$PREFIX.balances"     --config cleanup.policy=compact
create "$PREFIX.duplicates"   --config cleanup.policy=delete  --config retention.ms=-1

echo "→ Настройки"
for t in $ALL; do
    topics --describe --topic "$t" | head -1 | sed 's/^/  /'
done
