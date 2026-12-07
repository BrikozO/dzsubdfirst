package ru.cu;

import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransferStreamsAppTest {

    private static final TransferStreamsApp.Config CONFIG =
            new TransferStreamsApp.Config("dummy:9092", "transfers", "test", "exactly_once");
    private static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    @TempDir
    Path stateDir;

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> input;
    private TestOutputTopic<String, String> ledger;
    private TestOutputTopic<String, String> balances;
    private TestOutputTopic<String, String> duplicates;

    @BeforeEach
    void setUp() {
        Properties props = TransferStreamsApp.streamsProperties(CONFIG);
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        driver = new TopologyTestDriver(TransferStreamsApp.buildTopology(CONFIG), props, T0);
        input = driver.createInputTopic("transfers", new StringSerializer(), new StringSerializer());
        ledger = driver.createOutputTopic("test.ledger", new StringDeserializer(), new StringDeserializer());
        balances = driver.createOutputTopic("test.balances", new StringDeserializer(), new StringDeserializer());
        duplicates = driver.createOutputTopic("test.duplicates", new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void newTransferProducesTwoEntriesAndTwoBalances() {
        input.pipeInput("tx-00201", "a084 a117 21", T0);

        assertEquals(List.of(
                KeyValue.pair("a084", "tx-00201 -21"),
                KeyValue.pair("a117", "tx-00201 +21")), ledger.readKeyValuesToList());
        assertEquals(List.of(
                KeyValue.pair("a084", "-21"),
                KeyValue.pair("a117", "21")), balances.readKeyValuesToList());
        assertTrue(duplicates.isEmpty());
    }

    @Test
    void balancesAccumulateEveryChange() {
        input.pipeInput("tx-1", "cash a1 100", T0);
        input.pipeInput("tx-2", "a1 a2 30", T0.plusMillis(20));

        assertEquals(List.of(
                KeyValue.pair("cash", "-100"),
                KeyValue.pair("a1", "100"),
                KeyValue.pair("a1", "70"),
                KeyValue.pair("a2", "30")), balances.readKeyValuesToList());
    }

    @Test
    void duplicateGoesToDuplicatesWithoutEntries() {
        input.pipeInput("tx-1", "a1 a2 21", T0);
        input.pipeInput("tx-1", "a1 a2 21", T0.plusSeconds(5));
        input.pipeInput("tx-1", "a1 a2 21", T0.plusSeconds(29));

        assertEquals(2, ledger.readKeyValuesToList().size());
        assertEquals(List.of(
                KeyValue.pair("tx-1", "a1 a2 21"),
                KeyValue.pair("tx-1", "a1 a2 21")), duplicates.readKeyValuesToList());
        assertEquals(2, balances.readKeyValuesToList().size());
    }

    @Test
    void duplicateAfterTtlIsTreatedAsNewTransfer() {
        input.pipeInput("tx-1", "a1 a2 21", T0);
        // Другой перевод двигает stream time за срок хранения – пунктуатор удаляет tx-1.
        input.pipeInput("tx-2", "a3 a4 5", T0.plus(DedupProcessor.TTL).plusSeconds(20));
        input.pipeInput("tx-1", "a1 a2 21", T0.plus(DedupProcessor.TTL).plusSeconds(21));

        assertEquals(6, ledger.readKeyValuesToList().size());
        assertTrue(duplicates.isEmpty());
    }

    @Test
    void duplicateJustAfterTtlIsNewEvenBeforePurge() {
        input.pipeInput("tx-1", "a1 a2 21", T0);
        input.pipeInput("tx-1", "a1 a2 21", T0.plus(DedupProcessor.TTL).plusMillis(1));

        assertEquals(4, ledger.readKeyValuesToList().size());
        assertTrue(duplicates.isEmpty());
    }

    @Test
    void malformedRecordIsSkipped() {
        input.pipeInput("tx-1", "a1 a2", T0);
        input.pipeInput("tx-2", "a1 a2 x", T0);
        input.pipeInput("tx-3", "a1 a2 -5", T0);

        assertTrue(ledger.isEmpty());
        assertTrue(balances.isEmpty());
        assertTrue(duplicates.isEmpty());
    }

    @Test
    void topologyHasDedupAndBalancesInDifferentSubtopologies() {
        Topology topology = TransferStreamsApp.buildTopology(CONFIG);
        TopologyDescription description = topology.describe();
        assertEquals(2, description.subtopologies().size());
        String text = description.toString();
        assertTrue(text.contains("ledger-by-account-repartition"), text);
        assertTrue(text.contains(DedupProcessor.STORE), text);
        assertTrue(text.contains(TransferStreamsApp.BALANCES_STORE), text);
    }

    /** Полный контрольный набор (generate.sh --print) в порядке отправки, 50 записей/с. */
    @Test
    void fullDatasetMatchesReference() throws IOException {
        List<String[]> stream = readLines("/stream.txt", "\\|", 2);
        Instant ts = T0;
        for (String[] r : stream) {
            input.pipeInput(r[0], r[1], ts);
            ts = ts.plus(Duration.ofMillis(20));
        }

        Map<String, Long> expectedBalances = new HashMap<>();
        Map<String, Integer> expectedDups = new HashMap<>();
        int transfers = 0;
        for (String[] r : readLines("/reference.txt", " ", 5)) {
            switch (r[0]) {
                case "T" -> transfers++;
                case "D" -> expectedDups.put(r[1], Integer.parseInt(r[2]));
                case "B" -> expectedBalances.put(r[1], Long.parseLong(r[2]));
                default -> { }
            }
        }

        List<KeyValue<String, String>> ledgerRecords = ledger.readKeyValuesToList();
        assertEquals(2 * transfers, ledgerRecords.size());
        Map<String, Integer> entriesPerTransfer = new HashMap<>();
        for (KeyValue<String, String> kv : ledgerRecords) {
            entriesPerTransfer.merge(kv.value.split(" ")[0], 1, Integer::sum);
        }
        assertEquals(transfers, entriesPerTransfer.size());
        assertTrue(entriesPerTransfer.values().stream().allMatch(c -> c == 2));

        Map<String, Integer> gotDups = new HashMap<>();
        for (KeyValue<String, String> kv : duplicates.readKeyValuesToList()) {
            gotDups.merge(kv.key, 1, Integer::sum);
        }
        assertEquals(expectedDups, gotDups);
        assertEquals(949, gotDups.values().stream().mapToInt(Integer::intValue).sum());

        Map<String, Long> lastBalances = new HashMap<>();
        List<KeyValue<String, String>> balanceRecords = balances.readKeyValuesToList();
        for (KeyValue<String, String> kv : balanceRecords) {
            lastBalances.put(kv.key, Long.parseLong(kv.value));
        }
        assertEquals(2 * transfers, balanceRecords.size());
        assertEquals(expectedBalances, lastBalances);
        assertEquals(-2548410L, lastBalances.get("cash"));
        assertEquals(0L, lastBalances.values().stream().mapToLong(Long::longValue).sum());
    }

    private static List<String[]> readLines(String resource, String separator, int limit) throws IOException {
        List<String[]> lines = new ArrayList<>();
        try (InputStream in = TransferStreamsAppTest.class.getResourceAsStream(resource);
             BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isBlank()) {
                    lines.add(line.split(separator, limit));
                }
            }
        }
        return lines;
    }
}
