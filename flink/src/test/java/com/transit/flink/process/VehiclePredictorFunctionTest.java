package com.transit.flink.process;

import com.transit.flink.geo.ShapeGeometry;
import com.transit.flink.geo.StaticShapeCache;
import com.transit.flink.geo.StaticShapeCache.StaticSnapshot;
import com.transit.flink.geo.StaticShapeCache.TripRef;
import com.transit.flink.model.EnrichedVehiclePosition;
import com.transit.flink.model.RouteInfo;
import com.transit.flink.model.VehiclePosition;
import com.transit.flink.serde.EnrichedVehicleSerializationSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VehiclePredictorFunctionTest {

    private KeyedOneInputStreamOperatorTestHarness<String, VehiclePosition, EnrichedVehiclePosition> harness;

    @BeforeEach
    void setUp() throws Exception {
        // Straight 1,000m East-West route segment from (-73.60, 45.50) to (-73.50, 45.50)
        GeometryFactory gf = new GeometryFactory();
        LineString line = gf.createLineString(new Coordinate[]{
                new Coordinate(-73.60, 45.50),
                new Coordinate(-73.55, 45.50),
                new Coordinate(-73.50, 45.50)
        });
        ShapeGeometry shape = new ShapeGeometry("shape-1", 1000.0, line);
        RouteInfo route51 = new RouteInfo("51", "Édouard-Montpetit", 3, "#009EE0", "Day");
        StaticShapeCache cache = StaticShapeCache.fromSnapshot(new StaticSnapshot(
                Map.of(
                        "STM:trip-1", new TripRef("STM:shape-1", 0),
                        "STM:trip-2", new TripRef("STM:shape-1", 1)),
                Map.of("STM:shape-1", shape),
                Map.of("STM:51", route51),
                Map.of("STM:51:0", "East", "STM:51:1", "West")));

        VehiclePredictorFunction fn = new VehiclePredictorFunction(cache, 25.0);
        harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(fn),
                VehiclePosition::vehicleKey,
                Types.STRING);
        harness.open();
    }

    @AfterEach
    void tearDown() throws Exception {
        harness.close();
    }

    private static VehiclePosition ping(
            String vehicleId, String tripId, double lon, double lat,
            Double speed, String status, long ts) {
        VehiclePosition vp = new VehiclePosition();
        vp.agencyId = "STM";
        vp.entityId = vehicleId;
        vp.vehicleId = vehicleId;
        vp.tripId = tripId;
        vp.routeId = "51";
        vp.longitude = lon;
        vp.latitude = lat;
        vp.speed = speed;
        vp.currentStatus = status;
        vp.timestamp = ts;
        return vp;
    }

    @Test
    void firstMovingPingUsesDefaultSpeedAndSlicesPath() throws Exception {
        harness.processElement(ping("bus-1", "trip-1", -73.59, 45.50, null, "IN_TRANSIT_TO", 1000L), 1000L);

        List<EnrichedVehiclePosition> results = harness.extractOutputValues();
        assertEquals(1, results.size());
        EnrichedVehiclePosition out = results.get(0);

        // Default speed 6.5 m/s = 23.4 km/h; first ping has no prediction error yet
        assertEquals(23.4, out.estSpeedKmh);
        assertNull(out.predErrorM);
        assertEquals(25.0, out.horizonSec);
        assertNotNull(out.predictedPath);
        assertTrue(out.predictedPath.length >= 2);
        assertEquals(-73.59, out.predictedPath[0][0], 1e-6);
        assertTrue(out.predictedPath[out.predictedPath.length - 1][0] > -73.59);

        // Route metadata and direction enriched from Postgres routes + trips + directions tables
        assertEquals("51", out.routeShortName);
        assertEquals("Édouard-Montpetit", out.routeLongName);
        assertEquals(3, out.routeType);
        assertEquals("#009EE0", out.routeColor);
        assertEquals("Day", out.routeDesc);
        assertEquals(0, out.directionId);
        assertEquals("East", out.direction);
    }

    @Test
    void secondPingOnSameTripComputesEmaSpeedAndPredictionError() throws Exception {
        // Ping 1 at frac=0.10 (s=100m), gpsSpeed=10 m/s
        harness.processElement(ping("bus-1", "trip-1", -73.59, 45.50, 10.0, "IN_TRANSIT_TO", 1000L), 1000L);
        // Ping 2 20s later at frac=0.35 (s=350m) -> obsSpeed = 250/20 = 12.5 m/s
        // expectedS = 100 + 10*20 = 300m -> predError = 350 - 300 = +50.0m
        // ema = 0.4*12.5 + 0.3*10.0 + 0.3*10.0 = 11.0 m/s = 39.6 km/h
        harness.processElement(ping("bus-1", "trip-1", -73.565, 45.50, 10.0, "IN_TRANSIT_TO", 1020L), 1020L);

        List<EnrichedVehiclePosition> results = harness.extractOutputValues();
        assertEquals(2, results.size());
        EnrichedVehiclePosition second = results.get(1);

        assertEquals(39.6, second.estSpeedKmh);
        assertEquals(50.0, second.predErrorM);
        assertNotNull(second.predictedPath);
    }

    @Test
    void stoppedVehicleWithNoSpeedProducesNullPath() throws Exception {
        harness.processElement(ping("bus-2", "trip-1", -73.58, 45.50, null, "STOPPED_AT", 1000L), 1000L);

        EnrichedVehiclePosition out = harness.extractOutputValues().get(0);
        assertEquals(0.0, out.estSpeedKmh);
        assertNull(out.predictedPath);
    }

    @Test
    void tripSwitchResetsPredictionError() throws Exception {
        harness.processElement(ping("bus-1", "trip-1", -73.59, 45.50, 10.0, "IN_TRANSIT_TO", 1000L), 1000L);
        harness.processElement(ping("bus-1", "trip-1", -73.565, 45.50, 10.0, "IN_TRANSIT_TO", 1020L), 1020L);
        harness.processElement(ping("bus-1", "trip-2", -73.59, 45.50, 8.0, "IN_TRANSIT_TO", 1040L), 1040L);

        EnrichedVehiclePosition switched = harness.extractOutputValues().get(2);
        assertEquals(28.8, switched.estSpeedKmh); // 8.0 * 3.6
        assertNull(switched.predErrorM);
        assertEquals(1, switched.directionId);
        assertEquals("West", switched.direction);
    }

    @Test
    void unmatchedTripPassesThroughWithoutShapePredictionButStillEnrichesRoute() throws Exception {
        harness.processElement(ping("bus-3", "unknown-trip", -73.58, 45.50, 5.0, "IN_TRANSIT_TO", 1000L), 1000L);

        EnrichedVehiclePosition out = harness.extractOutputValues().get(0);
        assertEquals("bus-3", out.vehicleId);
        assertNull(out.estSpeedKmh);
        assertNull(out.predictedPath);
        assertEquals("51", out.routeShortName);
        assertEquals("Édouard-Montpetit", out.routeLongName);
        assertEquals("#009EE0", out.routeColor);
    }

    @Test
    void unknownRouteLeavesRouteFieldsNullAndSerializesJson() throws Exception {
        VehiclePosition vp = ping("bus-4", "trip-1", -73.59, 45.50, 8.0, "IN_TRANSIT_TO", 1000L);
        vp.routeId = "999";
        harness.processElement(vp, 1000L);

        EnrichedVehiclePosition out = harness.extractOutputValues().get(0);
        assertNull(out.routeShortName);
        assertNull(out.routeLongName);
        assertNull(out.routeType);
        assertNull(out.routeColor);
        assertNull(out.routeDesc);

        EnrichedVehicleSerializationSchema schema =
                new EnrichedVehicleSerializationSchema("transit.vehicle-positions-enriched");
        ProducerRecord<byte[], byte[]> rec = schema.serialize(out, null, 1000L);
        String json = new String(rec.value(), StandardCharsets.UTF_8);
        assertTrue(json.contains("\"route_short_name\":null"));
        assertTrue(json.contains("\"route_long_name\":null"));
        assertTrue(json.contains("\"route_color\":null"));
    }
}
