package com.transit.flink.process;

/**
 * Per-vehicle Flink keyed state stored in {@link org.apache.flink.api.common.state.ValueState}
 * for each {@code agency_id:vehicle_id} key.
 *
 * <p>Kept as a public-field POJO with a no-arg constructor for Flink's native POJO serializer.
 */
public class VehicleState {

    public String tripId;
    public double lastS;
    public long lastTs;
    public double emaSpeedMps;
    public double lastPredS;
    public Double predErrorM;

    public VehicleState() {}

    public VehicleState(
            String tripId,
            double lastS,
            long lastTs,
            double emaSpeedMps,
            double lastPredS,
            Double predErrorM) {
        this.tripId = tripId;
        this.lastS = lastS;
        this.lastTs = lastTs;
        this.emaSpeedMps = emaSpeedMps;
        this.lastPredS = lastPredS;
        this.predErrorM = predErrorM;
    }
}
