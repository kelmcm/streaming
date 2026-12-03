package com.transit.flink.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.transit.flink.model.EnrichedVehiclePosition;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

/**
 * Serializes {@link EnrichedVehiclePosition} records to JSON for Kafka, preserving
 * {@code agency_id:vehicle_id} as the Kafka message key so per-vehicle ordering is maintained.
 */
public class EnrichedVehicleSerializationSchema
        implements KafkaRecordSerializationSchema<EnrichedVehiclePosition> {

    private final String topic;
    private transient ObjectMapper mapper;

    public EnrichedVehicleSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public void open(
            SerializationSchema.InitializationContext context,
            KafkaSinkContext sinkContext) {
        this.mapper = new ObjectMapper();
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            EnrichedVehiclePosition element,
            KafkaSinkContext context,
            Long timestamp) {
        if (mapper == null) {
            mapper = new ObjectMapper();
        }
        try {
            byte[] key = element.vehicleKey().getBytes(StandardCharsets.UTF_8);
            byte[] value = mapper.writeValueAsBytes(element);
            return new ProducerRecord<>(topic, key, value);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize EnrichedVehiclePosition", e);
        }
    }
}
