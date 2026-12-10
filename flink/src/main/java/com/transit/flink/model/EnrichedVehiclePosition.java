package com.transit.flink.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Enriched VehiclePosition published by Flink to {@code transit.vehicle-positions-enriched}
 * and forwarded directly over SSE to the MapLibre frontend.
 */
public class EnrichedVehiclePosition extends VehiclePosition {

    @JsonProperty("est_speed_kmh")
    public Double estSpeedKmh;

    @JsonProperty("pred_error_m")
    public Double predErrorM;

    @JsonProperty("horizon_sec")
    public Double horizonSec;

    /** Predicted street-snapped path as {@code [[lon, lat], ...]}, or null if stationary/unmatched. */
    @JsonProperty("predicted_path")
    public double[][] predictedPath;

    @JsonProperty("route_short_name")
    public String routeShortName;

    @JsonProperty("route_long_name")
    public String routeLongName;

    @JsonProperty("route_type")
    public Integer routeType;

    @JsonProperty("route_color")
    public String routeColor;

    @JsonProperty("route_desc")
    public String routeDesc;

    @JsonProperty("direction")
    public String direction;

    public EnrichedVehiclePosition() {}

    public static EnrichedVehiclePosition from(VehiclePosition raw) {
        EnrichedVehiclePosition out = new EnrichedVehiclePosition();
        out.agencyId = raw.agencyId;
        out.entityId = raw.entityId;
        out.vehicleId = raw.vehicleId;
        out.tripId = raw.tripId;
        out.routeId = raw.routeId;
        out.directionId = raw.directionId;
        out.latitude = raw.latitude;
        out.longitude = raw.longitude;
        out.bearing = raw.bearing;
        out.speed = raw.speed;
        out.stopId = raw.stopId;
        out.currentStopSequence = raw.currentStopSequence;
        out.currentStatus = raw.currentStatus;
        out.occupancyStatus = raw.occupancyStatus;
        out.congestionLevel = raw.congestionLevel;
        out.timestamp = raw.timestamp;
        return out;
    }
}
