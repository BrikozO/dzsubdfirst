#!/usr/bin/env bash
# Опыт с аварийными остановками экземпляров Kafka Streams (раздел 5 задания). Запускается на хосте.
#
# Запуск:  ./run-experiment.sh <префикс> <гарантия>
#   ./run-experiment.sh eos  exactly_once
#   ./run-experiment.sh alos at_least_once
#
# Перед запуском соберите приложение: docker compose run --rm maven mvn -q -f streams-app clean package
#
# Что делает:
#   1. останавливает стенд с очисткой томов, поднимает Kafka заново, создаёт топики (create-topics.sh);
#   2. запускает два экземпляра приложения с заданными префиксом и гарантией и ждёт RUNNING;
#   3. запускает поставщика (generate.sh) и во время отправки дважды аварийно останавливает экземпляры:
#        +KILL1_AT с  docker kill hw-transfers-streams-1, через DOWN_FOR с  docker start
#        +KILL2_AT с  docker kill hw-transfers-streams-2, через DOWN_FOR с  docker start
#   4. ждёт конца отправки и нулевого отставания группы transfers-<префикс>;
#   5. выполняет check.sh и сохраняет в results/<префикс>/ журналы, время сбоев, хронологию (timeline.sh)
#      и настройки внутренних топиков.
#
# Переменные окружения: KILL1_AT (40), KILL2_AT (100), DOWN_FOR (20) – секунды от старта поставщика;
#   COLLECT_ONLY=1 – только собрать журналы и внутренние топики опыта, стенд которого ещё поднят
#                    (журналы берутся из текущих контейнеров streams).
set -euo pipefail

cd "$(dirname "$0")"

PREFIX=${1:-}
GUARANTEE=${2:-}
if [ -z "$PREFIX" ] || [ -z "$GUARANTEE" ]; then
    echo "Использование: $0 <префикс> <at_least_once|exactly_once>" >&2
    exit 2
fi
KILL1_AT=${KILL1_AT:-40}
KILL2_AT=${KILL2_AT:-100}
DOWN_FOR=${DOWN_FOR:-20}

GROUP="transfers-$PREFIX"
OUT="results/$PREFIX"
FAILURES="$OUT/failures.txt"
APP1=hw-transfers-streams-1
APP2=hw-transfers-streams-2
COMPOSE=(docker compose --profile flink --profile streams)

if [ ! -f streams-app/target/transfers-streams.jar ]; then
    echo "Нет streams-app/target/transfers-streams.jar: соберите приложение" >&2
    exit 1
fi

now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
log() { echo "[$(now)] $*" | tee -a "$FAILURES"; }
kafka() { docker compose exec -T kafka-1 "/opt/kafka/bin/$1" --bootstrap-server kafka-1:9092 "${@:2}"; }
input_records() {
    kafka kafka-get-offsets.sh --topic transfers --time latest 2>/dev/null | awk -F: '{ s += $NF } END { print s + 0 }'
}
# Ждёт, пока с момента T0 пройдёт $1 секунд.
sleep_until() {
    local wait=$(( T0 + $1 - $(date +%s) ))
    if [ "$wait" -gt 0 ]; then sleep "$wait"; fi
}
# Журналы приложения и настройки внутренних топиков, которые создала Kafka Streams (transfers-<префикс>-*).
collect_logs_and_topics() {
    echo "→ Журналы и внутренние топики"
    docker compose --profile streams logs -t --no-color streams > "$OUT/app.log"
    local all t desc
    all=$(kafka kafka-topics.sh --list)
    for t in $(echo "$all" | grep "^$GROUP-"); do
        # Вывод сначала целиком в переменную: head в конвейере обрывает docker compose exec (SIGPIPE, код 255).
        desc=$(kafka kafka-topics.sh --describe --topic "$t")
        echo "$desc" | sed -n 1p | awk -F'\t' '{
            out = ""
            for (i = 1; i <= NF; i++) if ($i !~ /^TopicId:/) out = out (out == "" ? "" : "  ") $i
            print out }'
    done > "$OUT/internal-topics.txt"
    cat "$OUT/internal-topics.txt"
    log "готово, результаты в $OUT/"
    ./timeline.sh "$PREFIX" > /dev/null
}
if [ "${COLLECT_ONLY:-0}" = "1" ]; then
    collect_logs_and_topics
    exit 0
fi

crash() {
    local container=$1 at=$2
    sleep_until "$at"
    log "отправлено поставщиком: $(input_records) из 8949"
    log "\$ docker kill $container"
    docker kill "$container" >/dev/null
    sleep_until $(( at + DOWN_FOR ))
    log "\$ docker start $container"
    docker start "$container" >/dev/null
}

rm -rf "$OUT"
mkdir -p "$OUT"
: > "$FAILURES"
log "опыт $PREFIX, гарантия $GUARANTEE"

echo "→ Стенд с чистого листа"
"${COMPOSE[@]}" down -v --remove-orphans
docker compose up -d
docker compose run --rm -T tools create-topics.sh "$PREFIX" | tee "$OUT/create-topics.log"

echo "→ Запуск двух экземпляров приложения"
OUTPUT_PREFIX=$PREFIX GUARANTEE=$GUARANTEE docker compose --profile streams up -d streams
for c in $APP1 $APP2; do
    for i in $(seq 1 120); do
        if docker logs "$c" 2>&1 | grep -q -- '-> RUNNING'; then break; fi
        if [ "$i" -eq 120 ]; then echo "$c не перешёл в RUNNING" >&2; exit 1; fi
        sleep 1
    done
done
log "оба экземпляра в состоянии RUNNING"

echo "→ Поставщик и сбои"
T0=$(date +%s)
log "\$ docker compose run --rm tools generate.sh"
docker compose run --rm -T tools generate.sh 2>&1 \
    | while IFS= read -r line; do printf '[%s] %s\n' "$(now)" "$line"; done > "$OUT/generate.log" &
GEN_PID=$!

crash $APP1 "$KILL1_AT"
crash $APP2 "$KILL2_AT"

wait "$GEN_PID"
log "поставщик закончил отправку: $(input_records) записей в transfers"
cat "$OUT/generate.log"

echo "→ Жду нулевого отставания группы $GROUP"
zero_streak=0
desc=""
for i in $(seq 1 120); do
    if desc=$(kafka kafka-consumer-groups.sh --describe --group "$GROUP" 2>/dev/null); then
        # Готово, если по всем партициям transfers и repartition-топика LAG = 0, а прочитано 8949 входных записей.
        state=$(echo "$desc" | awk '
            $2 == "transfers" || $2 ~ /-repartition$/ {
                rows++
                if ($6 != "0") busy = 1
                if ($2 == "transfers") consumed += $4
            }
            END { print (rows == 12 && !busy && consumed == 8949) ? "done" : "busy" }')
        if [ "$state" = "done" ]; then
            zero_streak=$((zero_streak + 1))
            if [ "$zero_streak" -ge 2 ]; then break; fi
        else
            zero_streak=0
        fi
    fi
    sleep 5
done
echo "$desc" | tee "$OUT/consumer-group.txt"
log "отставание группы $GROUP нулевое"

echo "→ Проверка"
docker compose run --rm -T tools check.sh "$PREFIX" > "$OUT/check.log" 2>&1 || true
cat "$OUT/check.log"

collect_logs_and_topics
