package ma.dimba.exercice3.controllers;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

import static ma.dimba.exercice3.streams.ClickCountStreamsApp.GLOBAL_KEY;

@RestController
public class ClickCountController {

    private final ma.dimba.exercice3.rest.ClickCountListener listener;

    @Autowired
    public ClickCountController(ma.dimba.exercice3.rest.ClickCountListener listener) {
        this.listener = listener;
    }

    @GetMapping("/clicks/count")
    public Map<String, Object> getClickCounts() {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("totalClicks", listener.getCounts().getOrDefault(GLOBAL_KEY, 0L));
        listener.getCounts().forEach((key, value) -> {
            if (!GLOBAL_KEY.equals(key)) {
                response.put(key, value);
            }
        });
        return response;
    }
}
