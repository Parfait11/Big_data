package ma.dimba.exercice3.streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;


public class ClickCountStreamsApp {

    private static final Logger log = LoggerFactory.getLogger(ClickCountStreamsApp.class);

    public static final String INPUT_TOPIC = "clicks";
    public static final String OUTPUT_TOPIC = "click-counts";
    public static final String GLOBAL_KEY = "TOTAL";

    public static void main(String[] args) {
        Properties props = buildProperties();

        StreamsBuilder builder = new StreamsBuilder();
        Topology topology = buildTopology(builder);

        log.info("Topologie Kafka Streams:\n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Arret de l'application de comptage de clics...");
            streams.close();
            latch.countDown();
        }));

        streams.start();

        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static Topology buildTopology(StreamsBuilder builder) {
        KStream<String, String> clicks = builder.stream(INPUT_TOPIC);

        KTable<String, Long> countsByUser = clicks.groupByKey()
                .count(Materialized.as("click-counts-by-user"));

        countsByUser.toStream()
                .mapValues(String::valueOf)
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        KTable<String, Long> totalCount = clicks
                .groupBy((key, value) -> GLOBAL_KEY, Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.as("click-counts-total"));

        totalCount.toStream()
                .mapValues(String::valueOf)
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        return builder.build();
    }

    public static Properties buildProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "click-count-streams-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        return props;
    }
}
