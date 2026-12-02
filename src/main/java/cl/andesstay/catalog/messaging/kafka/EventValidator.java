package cl.andesstay.catalog.messaging.kafka;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.util.Comparator;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

/**
 * Valida los DTO recibidos con sus anotaciones Bean Validation antes de tocar la lógica de negocio.
 * Rechaza también versiones de contrato más nuevas que la que este servicio sabe interpretar.
 */
@Component
public class EventValidator {
    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    public <T> T validate(T payload, int schemaVersion, int supportedSchemaVersion) {
        if (payload == null) throw new InvalidEventException("Mensaje sin contenido (null)");
        if (schemaVersion > supportedSchemaVersion)
            throw new InvalidEventException("schemaVersion " + schemaVersion + " no soportada (máximo " + supportedSchemaVersion + ")");
        var violations = validator.validate(payload);
        if (!violations.isEmpty()) {
            throw new InvalidEventException("Contrato inválido: " + violations.stream()
                .sorted(Comparator.comparing(v -> v.getPropertyPath().toString()))
                .map(v -> v.getPropertyPath() + " " + v.getMessage())
                .collect(Collectors.joining(", ")));
        }
        return payload;
    }
}
