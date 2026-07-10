package ma.dimba.exercice3.rest;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;

@Component
public class ClickCountListener {

    private static final Logger log = LoggerFactory.getLogger(ClickCountListener.class);

    private final ConcurrentHashMap<String, Long> counts = new ConcurrentHashMap<>();

    @KafkaListener(topics = "click-counts", groupId = "click-count-rest-group")
    public void onMessage(@Payload String value, @Header(org.springframework.kafka.support.KafkaHeaders.RECEIVED_KEY) String key) {
        try {
            long count = Long.parseLong(value);
            counts.put(key, count);
            log.debug("Mise à jour du compteur pour '{}': {}", key, count);
        } catch (NumberFormatException e) {
            log.warn("Message ignoré (valeur non numérique) sur click-counts : key={}, value={}", key, value);
        }
    }

    public ConcurrentHashMap<String, Long> getCounts() {
        return counts;
    }
}
