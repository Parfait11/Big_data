package ma.dimba.exercice3.rest;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

import java.util.Collections;

@SpringBootApplication
public class ClickCountRestApp {

    public static void main(String[] args) {
        new SpringApplicationBuilder(ClickCountRestApp.class)
                .properties(Collections.singletonMap("server.port", "8082"))
                .run(args);
    }
}
