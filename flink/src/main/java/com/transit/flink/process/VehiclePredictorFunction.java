package com.transit.flink.process;

import com.transit.flink.config.PostgresConfig;
import com.transit.flink.geo.ShapeGeometry;
import com.transit.flink.geo.StaticShapeCache;
import com.transit.flink.model.EnrichedVehiclePosition;
import com.transit.flink.model.VehiclePosition;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Optional;

/**
 * Stateful Flink operator that snaps each vehicle's GPS coordinates onto its static GTFS
 * route shape (in memory via JTS), tracks per-vehicle EMA speed in Flink keyed state,
 * and emits an {@link EnrichedVehiclePosition} with a predicted trajectory.
 */
public class VehiclePredictorFunction
        extends KeyedProcessFunction<String, VehiclePosition, EnrichedVehiclePosition> {

    private static final double MAX_SPEED_MPS = 22.0;
    private static final double DEFAULT_MOVING_SPEED_MPS = 6.5;
    private static final double MIN_SLICE_FRAC_DELTA = 1e-5;
    private static final Duration STATE_TTL = Duration.ofHours(2);

    private final PostgresConfig postgresConfig;
    private final long refreshMinutes;
    private final double horizonSec;

    private transient StaticShapeCache shapeCache;
    private transient ValueState<VehicleState> vehicleState;

    /** Production constructor: loads static route geometries from Postgres in {@link #open}. */
    public VehiclePredictorFunction(
            PostgresConfig postgresConfig, long refreshMinutes, double horizonSec) {
        this.postgresConfig = postgresConfig;
        this.refreshMinutes = refreshMinutes;
        this.horizonSec = horizonSec;
    }

    /** Test constructor: injects an in-memory {@link StaticShapeCache} without Postgres. */
    public VehiclePredictorFunction(StaticShapeCache testCache, double horizonSec) {
        this.postgresConfig = null;
        this.refreshMinutes = 0;
        this.horizonSec = horizonSec;
        this.shapeCache = testCache;
    }

    @Override
    public void open(OpenContext openContext) {
        if (shapeCache == null && postgresConfig != null) {
            shapeCache = new StaticShapeCache(postgresConfig, refreshMinutes);
            shapeCache.start();
        }

        StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(STATE_TTL)
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        ValueStateDescriptor<VehicleState> descriptor =
                new ValueStateDescriptor<>("vehicle-state", VehicleState.class);
        descriptor.enableTimeToLive(ttlConfig);
        vehicleState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(VehiclePosition record, Context ctx, Collector<EnrichedVehiclePosition> out) throws Exception {
        EnrichedVehiclePosition enriched = EnrichedVehiclePosition.from(record);

        shapeCache.lookupRoute(record.agencyId, record.routeId).ifPresent(route -> {
            enriched.routeShortName = route.shortName();
            enriched.routeLongName = route.longName();
            enriched.routeType = route.routeType();
            enriched.routeColor = route.color();
            enriched.routeDesc = route.desc();
        });

        Integer effectiveDirectionId = record.directionId != null
                ? record.directionId
                : shapeCache.lookupDirectionId(record.agencyId, record.tripId).orElse(null);
        enriched.directionId = effectiveDirectionId;
        shapeCache.lookupDirection(record.agencyId, record.routeId, effectiveDirectionId)
                .ifPresent(dir -> enriched.direction = dir);

        if (record.tripId == null || record.longitude == null || record.latitude == null) {
            out.collect(enriched);
            return;
        }

        Optional<ShapeGeometry> maybeShape = shapeCache.lookupShape(record.agencyId, record.tripId);
        if (maybeShape.isEmpty()) {
            out.collect(enriched);
            return;
        }

        ShapeGeometry shape = maybeShape.get();
        double lengthM = shape.lengthM();
        double frac = shape.locateFraction(record.longitude, record.latitude);
        double sT = frac * lengthM;
        long ts = record.timestamp != null ? record.timestamp : 0L;
        VehicleState prev = vehicleState.value();

        Double gpsSpeed = record.speed != null
                ? Math.min(Math.max(record.speed, 0.0), MAX_SPEED_MPS)
                : null;

        double emaSpeedMps;
        Double predErrorM;

        if (prev != null && record.tripId.equals(prev.tripId)) {
            long deltaTs = ts - prev.lastTs;
            if (deltaTs > 0 && sT >= prev.lastS) {
                double obsSpeed = Math.min(Math.max((sT - prev.lastS) / (double) deltaTs, 0.0), MAX_SPEED_MPS);
                if (gpsSpeed != null) {
                    emaSpeedMps = 0.4 * obsSpeed + 0.3 * gpsSpeed + 0.3 * prev.emaSpeedMps;
                } else {
                    emaSpeedMps = 0.6 * obsSpeed + 0.4 * prev.emaSpeedMps;
                }
                double expectedS = Math.min(prev.lastS + prev.emaSpeedMps * deltaTs, lengthM);
                predErrorM = round1(sT - expectedS);
            } else {
                emaSpeedMps = prev.emaSpeedMps;
                predErrorM = prev.predErrorM;
            }
        } else {
            if (gpsSpeed != null) {
                emaSpeedMps = gpsSpeed;
            } else {
                emaSpeedMps = "STOPPED_AT".equals(record.currentStatus) ? 0.0 : DEFAULT_MOVING_SPEED_MPS;
            }
            predErrorM = null;
        }

        double effectiveSec = "STOPPED_AT".equals(record.currentStatus)
                ? horizonSec * 0.5
                : horizonSec;

        double predS = Math.min(sT + emaSpeedMps * effectiveSec, lengthM);
        double endFrac = lengthM > 0.0 ? Math.min(predS / lengthM, 1.0) : frac;

        vehicleState.update(new VehicleState(
                record.tripId, sT, ts, emaSpeedMps, predS, predErrorM));

        enriched.estSpeedKmh = round1(emaSpeedMps * 3.6);
        enriched.predErrorM = predErrorM;
        enriched.horizonSec = horizonSec;
        if (endFrac > frac + MIN_SLICE_FRAC_DELTA) {
            enriched.predictedPath = shape.slicePath(frac, endFrac);
        }

        out.collect(enriched);
    }

    @Override
    public void close() {
        if (shapeCache != null) {
            shapeCache.close();
        }
    }

    private static double round1(double value) {
        return Math.round(value * 10.0) / 10.0;
    }
}
