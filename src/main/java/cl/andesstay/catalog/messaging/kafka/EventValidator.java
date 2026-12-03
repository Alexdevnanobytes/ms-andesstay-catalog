// =====================================================================================================
// EventValidator · ms-andesstay-catalog
// ROL KAFKA: VALIDACIÓN DEL PAYLOAD de los mensajes consumidos.
// QUÉ HACE : aplica las anotaciones Bean Validation del DTO (@NotBlank, @Pattern, @NotNull...) y revisa
//            que la schemaVersion sea una que este servicio entiende. Si algo falla lanza
//            InvalidEventException, que el manejador de errores envía directo a la DLT sin reintentar.
// =====================================================================================================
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
    // Validador estándar de Jakarta Bean Validation (Hibernate Validator).
    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    // -------------------------------------------------------------------------------------------------
    // [VALIDAR] Devuelve el mismo payload si es válido; si no, lanza InvalidEventException.
    // -------------------------------------------------------------------------------------------------
    public <T> T validate(T payload, int schemaVersion, int supportedSchemaVersion) {
        // 1) Mensaje vacío.
        if (payload == null) throw new InvalidEventException("Mensaje sin contenido (null)");
        // 2) Versión de contrato más nueva que la soportada: no sabemos interpretarla.
        if (schemaVersion > supportedSchemaVersion)
            throw new InvalidEventException("schemaVersion " + schemaVersion + " no soportada (máximo " + supportedSchemaVersion + ")");
        // 3) Reglas declaradas en el DTO. Se juntan todas las violaciones en un solo mensaje legible.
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
