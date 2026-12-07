package ru.cu;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Сервис переводов между счетами на Kafka Streams – домашняя работа по неделям 13–14.
 * <p/>
 * Параметры передаются переменными окружения (их задаёт сервис streams в compose.yaml):
 *   BOOTSTRAP      адреса брокеров
 *   INPUT_TOPIC    входной топик, по умолчанию transfers
 *   OUTPUT_PREFIX  префикс выходных топиков: <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
 *   GUARANTEE      at_least_once или exactly_once
 * <p/>
 * Аргумент --describe печатает описание топологии и завершает работу.
 * <p/>
 * Сборка: mvn package, результат – target/transfers-streams.jar.
 */
public class TransferStreamsApp {

    static final String DEDUP_NODE = "dedup";
    static final String REPARTITION_NAME = "ledger-by-account";
    static final String BALANCES_STORE = "balances-store";

    record Config(String bootstrap, String inputTopic, String outputPrefix, String guarantee) {

        static Config fromEnv() {
            return new Config(
                env("BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
                env("INPUT_TOPIC", "transfers"),
                env("OUTPUT_PREFIX", null),
                env("GUARANTEE", "exactly_once")
            );
        }

        String applicationId() { return "transfers-" + outputPrefix; }
        String ledgerTopic() { return outputPrefix + ".ledger"; }
        String balancesTopic() { return outputPrefix + ".balances"; }
        String duplicatesTopic() { return outputPrefix + ".duplicates"; }

        /** Значение processing.guarantee по параметру запуска. */
        String processingGuarantee() {
            return switch (guarantee) {
                case "exactly_once", "exactly_once_v2" -> StreamsConfig.EXACTLY_ONCE_V2;
                case "at_least_once" -> StreamsConfig.AT_LEAST_ONCE;
                default -> throw new IllegalArgumentException(
                        "GUARANTEE должен быть at_least_once или exactly_once, получено: " + guarantee);
            };
        }

        private static String env(String name, String defaultValue) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) {
                if (defaultValue == null) {
                    throw new IllegalArgumentException("Не задана переменная окружения " + name);
                }
                return defaultValue;
            }
            return value;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Config config = Config.fromEnv();
        Topology topology = buildTopology(config);
        if (Arrays.asList(args).contains("--describe")) {
            System.out.println(topology.describe());
            return;
        }

        Properties props = streamsProperties(config);
        System.out.println("Запуск: " + config + ", processing.guarantee=" + props.get(StreamsConfig.PROCESSING_GUARANTEE_CONFIG));
        System.out.println(topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);
        CountDownLatch stopped = new CountDownLatch(1);
        streams.setStateListener((newState, oldState) -> {
            System.out.println("Состояние приложения: " + oldState + " -> " + newState);
            if (newState == KafkaStreams.State.ERROR) {
                stopped.countDown();
            }
        });
        streams.setUncaughtExceptionHandler(e -> {
            System.out.println("Необработанное исключение в потоке обработки, поток будет заменён: " + e);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });
        streams.setGlobalStateRestoreListener(new StateRestoreListener() {
            @Override
            public void onRestoreStart(TopicPartition partition, String store, long startOffset, long endOffset) {
                System.out.printf("Восстановление %s из %s: оффсеты %d..%d%n", store, partition, startOffset, endOffset);
            }

            @Override
            public void onBatchRestored(TopicPartition partition, String store, long batchEndOffset, long numRestored) {
            }

            @Override
            public void onRestoreEnd(TopicPartition partition, String store, long totalRestored) {
                System.out.printf("Восстановление %s из %s завершено: %d записей%n", store, partition, totalRestored);
            }
        });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(30));
            stopped.countDown();
        }));
        streams.start();
        stopped.await();
        if (streams.state() == KafkaStreams.State.ERROR) {
            streams.close(Duration.ofSeconds(30));
            System.exit(1);
        }
    }

    static Properties streamsProperties(Config config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, config.applicationId());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap());
        // Гарантия обработки: exactly_once_v2 – транзакционный продюсер на поток, выходные записи, changelog
        // и оффсеты входных топиков фиксируются одной транзакцией; at_least_once – без транзакций.
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, config.processingGuarantee());
        // commit.interval.ms не переопределяем: по умолчанию 100 мс для exactly_once и 30 с для at_least_once.

        // Надёжность внутренних топиков (changelog и repartition) – как у выходных топиков.
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.topicPrefix(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG), "2");
        props.put(StreamsConfig.producerPrefix(ProducerConfig.ACKS_CONFIG), "all");

        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        return props;
    }

    /**
     * Топология из двух подтопологий:
     * <pre>
     *   0: transfers → dedup [dedup-store] → route ─┬─ duplicate → &lt;p&gt;.duplicates
     *                                               └─ new → flatMap (ключ: id → счёт) ─┬─ &lt;p&gt;.ledger
     *                                                                                   └─ ledger-by-account-repartition
     *   1: ledger-by-account-repartition → aggregate [balances-store] → &lt;p&gt;.balances
     * </pre>
     */
    static Topology buildTopology(Config config) {
        StreamsBuilder builder = new StreamsBuilder();

        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(DedupProcessor.STORE), Serdes.String(), Serdes.Long()));

        KStream<String, Transfer> checked = builder
                .stream(config.inputTopic(), Consumed.with(Serdes.String(), Serdes.String()).withName("transfers-source"))
                .processValues(DedupProcessor::new, Named.as(DEDUP_NODE), DedupProcessor.STORE);

        Map<String, KStream<String, Transfer>> routes = checked
                .split(Named.as("route-"))
                .branch((id, t) -> t.duplicate(), Branched.as("duplicate"))
                .defaultBranch(Branched.as("new"));

        // Шаг 1. Дубли – в исходном виде.
        routes.get("route-duplicate")
                .mapValues(Transfer::raw, Named.as("duplicate-raw"))
                .to(config.duplicatesTopic(), Produced.with(Serdes.String(), Serdes.String()).withName("duplicates-sink"));

        // Шаг 2. Проводки: ключ меняется с идентификатора перевода на счёт.
        KStream<String, String> ledger = routes.get("route-new")
                .flatMap((id, t) -> List.of(
                        KeyValue.pair(t.from(), t.debitEntry()),
                        KeyValue.pair(t.to(), t.creditEntry())), Named.as("to-ledger-entries"));
        ledger.to(config.ledgerTopic(), Produced.with(Serdes.String(), Serdes.String()).withName("ledger-sink"));

        // Шаг 3. Балансы: после смены ключа записи перераспределяются по счёту через repartition-топик,
        // баланс счёта хранится в balances-store; кэш выключен, чтобы каждое изменение уходило отдельной записью.
        ledger
                .mapValues(TransferStreamsApp::entryAmount, Named.as("entry-amount"))
                .groupByKey(Grouped.with(REPARTITION_NAME, Serdes.String(), Serdes.Long()))
                .aggregate(
                        () -> 0L,
                        (account, amount, balance) -> balance + amount,
                        Named.as("balance-aggregate"),
                        Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(BALANCES_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Long())
                                .withCachingDisabled())
                .toStream(Named.as("balance-changes"))
                .mapValues(balance -> Long.toString(balance), Named.as("balance-to-string"))
                .to(config.balancesTopic(), Produced.with(Serdes.String(), Serdes.String()).withName("balances-sink"));

        return builder.build();
    }

    /** Сумма проводки «<id> ±<сумма>» со знаком. */
    static long entryAmount(String entry) {
        return Long.parseLong(entry.substring(entry.indexOf(' ') + 1));
    }
}
