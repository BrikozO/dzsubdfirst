package ru.cu;

import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Дедупликация переводов по идентификатору (ключу записи).
 * <p/>
 * Хранилище {@code dedup-store}: идентификатор → метка времени первой записи с этим идентификатором.
 * Это persistent key-value store (RocksDB) с changelog-топиком, поэтому оно переживает аварийную остановку
 * и переезд задачи на другой экземпляр, а в режиме exactly_once его изменения входят в ту же транзакцию,
 * что и выходные записи и оффсеты.
 * <p/>
 * Срок хранения отсчитывается по времени события (метке записи, которую ставит продюсер поставщика):
 * запись считается дублем, если тот же идентификатор встречался не раньше чем {@code ttl} назад.
 * Устаревшие идентификаторы удаляет пунктуатор по stream time; удаление попадает в changelog как tombstone.
 * <p/>
 * Ключ не меняется, поэтому процессор подключается через processValues и не требует перераспределения.
 */
class DedupProcessor implements FixedKeyProcessor<String, String, Transfer> {

    static final String STORE = "dedup-store";
    /** Дубль приходит не позже чем через 30 с; срок хранения берём с четырёхкратным запасом. */
    static final Duration TTL = Duration.ofMinutes(2);
    static final Duration PURGE_INTERVAL = Duration.ofSeconds(10);

    private FixedKeyProcessorContext<String, Transfer> context;
    private KeyValueStore<String, Long> seen;

    @Override
    public void init(FixedKeyProcessorContext<String, Transfer> context) {
        this.context = context;
        this.seen = context.getStateStore(STORE);
        context.schedule(PURGE_INTERVAL, PunctuationType.STREAM_TIME, this::purgeExpired);
    }

    @Override
    public void process(FixedKeyRecord<String, String> record) {
        Transfer transfer = Transfer.parse(record.key(), record.value());
        if (transfer == null) {
            System.out.printf("Пропущена запись не по формату: key=%s value=%s%n", record.key(), record.value());
            return;
        }
        long ts = record.timestamp();
        Long firstSeen = seen.get(transfer.id());
        if (firstSeen != null && ts - firstSeen <= TTL.toMillis()) {
            context.forward(record.withValue(transfer.asDuplicate()));
            return;
        }
        seen.put(transfer.id(), ts);
        context.forward(record.withValue(transfer));
    }

    /** Удаляет идентификаторы, которые старше срока хранения относительно текущего stream time задачи. */
    private void purgeExpired(long streamTime) {
        long threshold = streamTime - TTL.toMillis();
        List<String> expired = new ArrayList<>();
        try (KeyValueIterator<String, Long> it = seen.all()) {
            while (it.hasNext()) {
                KeyValue<String, Long> kv = it.next();
                if (kv.value < threshold) {
                    expired.add(kv.key);
                }
            }
        }
        for (String id : expired) {
            seen.delete(id);
        }
    }
}
