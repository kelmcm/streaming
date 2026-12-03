package com.transit.flink;

import com.transit.flink.config.PostgresConfig;
import com.transit.flink.model.EnrichedVehiclePosition;
import com.transit.flink.model.VehiclePosition;
import com.transit.flink.process.VehiclePredictorFunction;
import com.transit.flink.serde.EnrichedVehicleSerializationSchema;
import com.transit.flink.serde.VehiclePositionDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Main Apache Flink entry point:
 * - consumes raw GTFS-Realtime vehicle positions from Kafka,
 * - enriches them with static PostGIS route shapes and stateful EMA trajectory predictions, and
 * - publishes enriched records to {@code transit.vehicle-positions-enriched}.
 */
public final class VehiclePositionEnrichmentJob {

    private static final Logger LOG = LoggerFactory.getLogger(VehiclePositionEnrichmentJob.class);

    public static void main(String[] args) throws Exception {
        String bootstrapServers = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String inputTopic = envOrDefault("INPUT_TOPIC", "transit.vehicle-positions");
        String outputTopic = envOrDefault("OUTPUT_TOPIC", "transit.vehicle-positions-enriched");
        String groupId = envOrDefault("KAFKA_GROUP_ID", "transit.flink-enrichment");
        double horizonSec = Double.parseDouble(envOrDefault("HORIZON_SEC", "25.0"));
        long refreshMinutes = Long.parseLong(envOrDefault("STATIC_REFRESH_MINUTES", "30"));
        int parallelism = Integer.parseInt(envOrDefault("FLINK_PARALLELISM", "1"));

        PostgresConfig postgresConfig = PostgresConfig.fromEnv();

        LOG.info(
                "Starting VehiclePositionEnrichmentJob: kafka={}, in={}, out={}, group={}, parallelism={}, refreshMin={}",
                bootstrapServers, inputTopic, outputTopic, groupId, parallelism, refreshMinutes);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        // Periodic checkpointing lets KafkaSource commit offsets for consumer-lag visibility in Kafka UI.
        env.enableCheckpointing(60_000L);

        KafkaSource<VehiclePosition> source = KafkaSource.<VehiclePosition>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new VehiclePositionDeserializationSchema())
                .setProperty("partition.discovery.interval.ms", "60000")
                .build();

        Properties producerProps = new Properties();
        producerProps.setProperty("acks", "all");

        KafkaSink<EnrichedVehiclePosition> sink = KafkaSink.<EnrichedVehiclePosition>builder()
                .setBootstrapServers(bootstrapServers)
                .setKafkaProducerConfig(producerProps)
                .setRecordSerializer(new EnrichedVehicleSerializationSchema(outputTopic))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-vehicle-positions")
                .uid("kafka-vehicle-positions")
                .keyBy(VehiclePosition::vehicleKey)
                .process(new VehiclePredictorFunction(postgresConfig, refreshMinutes, horizonSec))
                .name("vehicle-predictor")
                .uid("vehicle-predictor")
                .sinkTo(sink)
                .name("kafka-vehicle-positions-enriched")
                .uid("kafka-vehicle-positions-enriched");

        env.execute("Transit Vehicle Enrichment");
    }

    private static String envOrDefault(String name, String defaultValue) {
        String value = System.getenv(name);
        return (value != null && !value.isBlank()) ? value : defaultValue;
    }
}
