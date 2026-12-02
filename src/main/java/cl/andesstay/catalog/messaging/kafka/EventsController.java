package cl.andesstay.catalog.messaging.kafka;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Vista de los últimos eventos Kafka (protegida por InternalSecurity, como todo el servicio). */
@RestController
public class EventsController {
    private final RecentEvents recent;
    public EventsController(RecentEvents recent) { this.recent = recent; }

    @GetMapping("/internal/events/recent")
    public List<RecentEvents.Entry> recent() { return recent.latest(); }
}
