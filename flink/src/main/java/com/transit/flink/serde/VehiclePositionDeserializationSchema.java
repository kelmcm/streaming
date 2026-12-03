package com.transit.flink.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.transit.flink.model.VehiclePosition;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/**
 * Deserializes UTF-8 JSON payloads from {@code transit.vehicle-positions} into
 * {@link VehiclePosition} POJOs. Malformed messages are logged and skipped instead
 * of failing the job.
 */
public class VehiclePositionDeserializationSchema implements DeserializationSchema<VehiclePosition> {

    private static final Logger LOG = LoggerFactory.getLogger(VehiclePositionDeserializationSchema.class);

    private transient ObjectMapper mapper;

    @Override
    public void open(InitializationContext context) {
        this.mapper = new ObjectMapper();
    }

    @Override
    public VehiclePosition deserialize(byte[] message) {
        if (message == null || message.length == 0) {
            return null;
        }
        if (mapper == null) {
            mapper = new ObjectMapper();
        }
        try {
            return mapper.readValue(message, VehiclePosition.class);
        } catch (Exception e) {
            LOG.warn(
                    "Skipping malformed VehiclePosition JSON: {} ({})",
                    new String(message, StandardCharsets.UTF_8),
                    e.getMessage());
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(VehiclePosition nextElement) {
        return false;
    }

    @Override
    public TypeInformation<VehiclePosition> getProducedType() {
        return TypeInformation.of(VehiclePosition.class);
    }
}
