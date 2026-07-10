package ma.dimba.exercice2;

import ma.dimba.common.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.common.utils.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import static ma.dimba.exercice3.streams.ClickCountStreamsApp.buildProperties;

public class WeatherAnalysisApp {

    private static final Logger log = LoggerFactory.getLogger(WeatherAnalysisApp.class);

    public static final String INPUT_TOPIC = "weather-data";
    public static final String OUTPUT_TOPIC = "station-averages";

    private static final double TEMPERATURE_THRESHOLD_CELSIUS = 30.0;

    public static void main(String[] args) {
        Properties props = buildProperties();

        StreamsBuilder builder = new StreamsBuilder();
        Topology topology = buildTopology(builder);

        log.info("Topologie Kafka Streams:\n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Arrêt de l'application d'analyse météo...");
            streams.close();
            latch.countDown();
        }));

        streams.setUncaughtExceptionHandler(exception -> {
            log.error("Erreur non gérée dans le stream météo, on redémarre le thread client", exception);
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
        JsonSerde<WeatherReading> readingSerde = new JsonSerde<>(WeatherReading.class);
        JsonSerde<WeatherStats> statsSerde = new JsonSerde<>(WeatherStats.class);

        //lecture du topic brut
        KStream<String, String> rawLines = builder.stream(INPUT_TOPIC);

        //extraction des champs
        KStream<String, WeatherReading> readings = rawLines.flatMapValues(WeatherAnalysisApp::parseLine);

        //filtrage de température > 30°C
        KStream<String, WeatherReading> filtered = readings.filter(
                (key, reading) -> reading.getTemperature() > TEMPERATURE_THRESHOLD_CELSIUS);

        //conversion Celsius -> Fahrenheit
        KStream<String, WeatherReading> converted = filtered.mapValues(
                reading -> new WeatherReading(reading.getStation(), celsiusToFahrenheit(reading.getTemperature()), reading.getHumidity()));

        //Regroupement par station
        KGroupedStream<String, WeatherReading> grouped = converted
                .selectKey((key, reading) -> reading.getStation())
                .groupByKey(Grouped.with(Serdes.String(), readingSerde));

        //moyenne de température et d'humidité par station
        KTable<String, WeatherStats> aggregated = grouped.aggregate(
                WeatherStats::new,
                (station, reading, currentStats) -> currentStats.add(reading),
                Materialized.<String, WeatherStats, KeyValueStore<Bytes, byte[]>>as("weather-stats-store")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(statsSerde)
        );

        //publication du résultat formaté dans station-averages
        aggregated.toStream()
                .mapValues(WeatherAnalysisApp::formatResult)
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        return builder.build();
    }


    static List<WeatherReading> parseLine(String line) {
        if (line == null || line.isBlank()) {
            log.warn("Ligne météo vide ignorée");
            return Collections.emptyList();
        }
        String[] fields = line.trim().split(",");
        if (fields.length != 3) {
            log.warn("Ligne météo mal formée ignorée : '{}'", line);
            return Collections.emptyList();
        }
        try {
            String station = fields[0].trim();
            double temperature = Double.parseDouble(fields[1].trim());
            double humidity = Double.parseDouble(fields[2].trim());
            return Collections.singletonList(new WeatherReading(station, temperature, humidity));
        } catch (NumberFormatException e) {
            log.warn("Ligne météo avec valeur non numérique ignorée : '{}'", line);
            return Collections.emptyList();
        }
    }

    static double celsiusToFahrenheit(double celsius) {
        return (celsius * 9.0 / 5.0) + 32.0;
    }

    static String formatResult(String station, WeatherStats stats) {
        return String.format(java.util.Locale.US,
                "%s : Temperature moyenne = %.1f F , Humidite moyenne = %.1f %%",
                station, stats.avgTemperature(), stats.avgHumidity());
    }
}
