package ma.dimba.exercice1;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;


public class TextCleaningApp {

    private static final Logger log = LoggerFactory.getLogger(TextCleaningApp.class);

    public static final String INPUT_TOPIC = "text-input";
    public static final String CLEAN_TOPIC = "text-clean";
    public static final String DEAD_LETTER_TOPIC = "text-dead-letter";

    private static final int MAX_LENGTH = 100;
    private static final String[] FORBIDDEN_WORDS = {"HACK", "SPAM", "XXX"};

    public static void main(String[] args) {
        Properties props = buildProperties();

        StreamsBuilder builder = new StreamsBuilder();
        Topology topology = buildTopology(builder);

        log.info("Topologie Kafka Streams (Exercice 1) :\n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Arrêt de l'application de nettoyage de texte...");
            streams.close();
            latch.countDown();
        }));

        streams.setUncaughtExceptionHandler(exception -> {
            log.error("Erreur non gérée dans le stream, on redémarre le thread client", exception);
            return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });

        streams.start();

        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static Topology buildTopology(StreamsBuilder builder) {
        KStream<String, String> source = builder.stream(INPUT_TOPIC);

        //Nettoyage du message
        KStream<String, String> cleaned = source.mapValues(TextCleaningApp::cleanMessage);

        //Routage selon la validité du message nettoyé
        cleaned.filter((key, value) -> isValid(value))
                .to(CLEAN_TOPIC);

        cleaned.filterNot((key, value) -> isValid(value))
                .to(DEAD_LETTER_TOPIC);

        return builder.build();
    }

    static String cleanMessage(String rawMessage) {
        if (rawMessage == null) {
            return "";
        }
        return rawMessage.trim()
                .replaceAll("\\s+", " ")
                .toUpperCase();
    }

    static boolean isValid(String cleanedMessage) {
        if (cleanedMessage == null || cleanedMessage.isBlank()) {
            return false;
        }
        if (cleanedMessage.length() > MAX_LENGTH) {
            return false;
        }
        for (String forbidden : FORBIDDEN_WORDS) {
            if (cleanedMessage.contains(forbidden)) {
                return false;
            }
        }
        return true;
    }

    private static Properties buildProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "text-cleaning-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                org.apache.kafka.streams.errors.LogAndContinueExceptionHandler.class);
        return props;
    }
}
