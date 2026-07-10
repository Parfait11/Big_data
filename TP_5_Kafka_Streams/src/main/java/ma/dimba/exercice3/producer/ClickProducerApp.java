package ma.dimba.exercice3.producer;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

import java.util.Collections;


@SpringBootApplication
public class ClickProducerApp {

    public static void main(String[] args) {
        new SpringApplicationBuilder(ClickProducerApp.class)
                .properties(Collections.singletonMap("server.port", "8081"))
                .run(args);
    }
}
