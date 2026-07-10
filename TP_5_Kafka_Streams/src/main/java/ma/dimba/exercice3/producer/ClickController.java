package ma.dimba.exercice3.producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;

import java.util.Map;

@Controller
public class ClickController {

    private static final Logger log = LoggerFactory.getLogger(ClickController.class);
    public static final String CLICKS_TOPIC = "clicks";

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    public ClickController(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }


    @GetMapping("/")
    public String index() {
        return "index";
    }

    @PostMapping("/click")
    @ResponseBody
    public Map<String, String> click(@RequestParam("userId") String userId) {
        kafkaTemplate.send(CLICKS_TOPIC, userId, "click");
        log.info("Clic envoyé pour l'utilisateur '{}'", userId);
        return Map.of("status", "ok", "userId", userId);
    }
}
