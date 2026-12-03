package com.transit.flink.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Raw GTFS-Realtime VehiclePosition record published by {@code transit-poller}
 * to {@code transit.vehicle-positions}.
 *
 * <p>Kept as a public-field POJO with a no-arg constructor so Flink uses its
 * native POJO serializer instead of falling back to Kryo.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class VehiclePosition {

    @JsonProperty("agency_id")
    public String agencyId;

    @JsonProperty("entity_id")
    public String entityId;

    @JsonProperty("vehicle_id")
    public String vehicleId;

    @JsonProperty("trip_id")
    public String tripId;

    @JsonProperty("route_id")
    public String routeId;

    @JsonProperty("direction_id")
    public Integer directionId;

    @JsonProperty("latitude")
    public Double latitude;

    @JsonProperty("longitude")
    public Double longitude;

    @JsonProperty("bearing")
    public Double bearing;

    @JsonProperty("speed")
    public Double speed;

    @JsonProperty("stop_id")
    public String stopId;

    @JsonProperty("current_stop_sequence")
    public Integer currentStopSequence;

    @JsonProperty("current_status")
    public String currentStatus;

    @JsonProperty("occupancy_status")
    public String occupancyStatus;

    @JsonProperty("congestion_level")
    public Integer congestionLevel;

    @JsonProperty("timestamp")
    public Long timestamp;

    public VehiclePosition() {}

    /** Composite key matching the Kafka message key produced by transit-poller. */
    public String vehicleKey() {
        return agencyId + ":" + vehicleId;
    }
}
