package cl.duoc.ms_barriodigital_audit.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class SolicitudEvent {

    // Metadatos del evento
    private String eventId;
    private String eventType;
    private String correlationId;
    private String source;
    private Integer version;

    // Datos del trámite
    private Long id;
    private String tipo;
    private String comunaId;
    private String titulo;
    private String descripcion;
    private String estado;
    private String timestamp;
}
