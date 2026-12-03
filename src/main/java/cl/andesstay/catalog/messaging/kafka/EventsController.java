// =====================================================================================================
// EventsController · ms-andesstay-catalog
// ROL KAFKA: OBSERVABILIDAD. Expone GET /internal/events/recent con los últimos eventos publicados y
//            consumidos (ver RecentEvents). Exige X-Internal-Token como todo el servicio; el BFF lo
//            reenvía al rol ADMIN como GET /api/kafka/events/catalog.
// =====================================================================================================
package cl.andesstay.catalog.messaging.kafka;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Vista de los últimos eventos Kafka (protegida por InternalSecurity, como todo el servicio). */
@RestController
public class EventsController {
    private final RecentEvents recent;
    public EventsController(RecentEvents recent) { this.recent = recent; }

    // -------------------------------------------------------------------------------------------------
    // [GET /internal/events/recent] Historial de eventos Kafka de este servicio.
    // -------------------------------------------------------------------------------------------------
    @GetMapping("/internal/events/recent")
    public List<RecentEvents.Entry> recent() { return recent.latest(); }
}
