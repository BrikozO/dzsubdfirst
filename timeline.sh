#!/bin/sh
# Хронология опыта по журналу приложения: запуски, состояния, восстановление хранилищ, отстранение (fencing)
# и переинициализация задач. Читает results/<префикс>/app.log и failures.txt, пишет results/<префикс>/timeline.txt.
#
# Запуск:  ./timeline.sh <префикс>
set -eu
cd "$(dirname "$0")"
PREFIX=${1:?Использование: timeline.sh <префикс>}
OUT="results/$PREFIX"
export LC_ALL=${LC_ALL:-en_US.UTF-8}

{
    echo "Сбои (failures.txt):"
    sed 's/^/  /' "$OUT/failures.txt"
    echo
    echo "Журнал приложения (app.log), время UTC:"
    grep -E 'Состояние приложения|Восстановление|being fenced|are corrupted and hence|Closed dirty|Запуск:|InvalidProducerEpoch' "$OUT/app.log" \
        | grep -v '| [0-9TZ:.-]* org.apache' \
        | sed -E 's/^(streams-[12])[^|]*\| ([0-9T:-]+)\.[0-9]+Z ([0-9:.]+ )?/\1 \2 /' \
        | awk '
        { inst = $1; ts = $2; msg = $0; sub(/^[^ ]+ [^ ]+ /, "", msg)
          if (msg ~ /Восстановление .* оффсеты/) { starts++; if (msg !~ /оффсеты 0\.\./) nonZero++; next }
          if (msg ~ /Восстановление .* завершено/) {
              key = inst " " ts " восстановлено"
              match(msg, /завершено: [0-9]+/); n = substr(msg, RSTART, RLENGTH); sub(/[^0-9]*/, "", n)
              records[key] += n; stores[key]++
          }
          else if (msg ~ /InvalidProducerEpoch/) key = inst " " ts " InvalidProducerEpochException: транзакция отменена координатором, эпоха продюсера повышена"
          else if (msg ~ /fenced/)    key = inst " " ts " поток отстранён (fenced), задачи закрываются как зомби"
          else if (msg ~ /corrupted/) key = inst " " ts " TaskCorrupted: локальное состояние без checkpoint стирается"
          else if (msg ~ /Closed dirty/) key = inst " " ts " задачи закрыты dirty"
          else if (msg ~ /Запуск/)    key = inst " " ts " запуск JVM"
          else key = inst " " ts " " msg
          if (!(key in seen)) { seen[key] = 1; order[++n_order] = key }
        }
        END {
          for (i = 1; i <= n_order; i++) {
              k = order[i]
              if (k ~ /восстановлено$/) {
                  printf "%s хранилищ: %d, записей changelog: %d\n", k, stores[k], records[k]
              } else print k
          }
          printf "~ итог: восстановлений хранилищ %d, из них не с нулевого оффсета changelog: %d\n", starts, nonZero
        }' \
        | sort -t' ' -k2,2 -s | sed 's/^/  /'
} > "$OUT/timeline.txt"
cat "$OUT/timeline.txt"
