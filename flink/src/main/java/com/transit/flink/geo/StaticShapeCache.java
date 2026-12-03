package com.transit.flink.geo;

import com.transit.flink.config.PostgresConfig;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.io.WKBReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * In-memory cache of static GTFS {@code trips -> shape_id} mappings and PostGIS
 * {@code shape_geoms} LineStrings, refreshed periodically in the background.
 *
 * <p>All lookups on the Flink event-processing thread are lock-free O(1) reads
 * against an immutable {@link StaticSnapshot}.
 */
public final class StaticShapeCache implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(StaticShapeCache.class);

    private static final String SHAPES_SQL =
            "SELECT agency_id, shape_id, length_m, ST_AsBinary(geom) FROM shape_geoms";

    private static final String TRIPS_SQL =
            "SELECT agency_id, trip_id, shape_id FROM trips WHERE shape_id IS NOT NULL";

    public record StaticSnapshot(
            Map<String, String> tripToShapeKey,
            Map<String, ShapeGeometry> shapes) {

        public static final StaticSnapshot EMPTY =
                new StaticSnapshot(Collections.emptyMap(), Collections.emptyMap());
    }

    private final PostgresConfig config;
    private final long refreshMinutes;
    private final AtomicReference<StaticSnapshot> snapshotRef;
    private ScheduledExecutorService scheduler;

    public StaticShapeCache(PostgresConfig config, long refreshMinutes) {
        this.config = config;
        this.refreshMinutes = refreshMinutes;
        this.snapshotRef = new AtomicReference<>(StaticSnapshot.EMPTY);
    }

    /** Static factory for unit tests with no Postgres connection. */
    public static StaticShapeCache fromSnapshot(StaticSnapshot snapshot) {
        StaticShapeCache cache = new StaticShapeCache(null, 0);
        cache.snapshotRef.set(snapshot);
        return cache;
    }

    /** Perform initial load and start periodic background refresh daemon. */
    public void start() {
        if (config == null) {
            return;
        }
        refresh();
        if (refreshMinutes > 0) {
            this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "static-shape-cache-refresh");
                t.setDaemon(true);
                return t;
            });
            scheduler.scheduleAtFixedRate(
                    this::refresh, refreshMinutes, refreshMinutes, TimeUnit.MINUTES);
        }
    }

    /** Look up the route {@link ShapeGeometry} for {@code (agencyId, tripId)}. */
    public Optional<ShapeGeometry> lookupShape(String agencyId, String tripId) {
        if (agencyId == null || tripId == null) {
            return Optional.empty();
        }
        StaticSnapshot snap = snapshotRef.get();
        String shapeKey = snap.tripToShapeKey().get(agencyId + ":" + tripId);
        if (shapeKey == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(snap.shapes().get(shapeKey));
    }

    /** Reload shapes and trip mappings from Postgres, atomically swapping the snapshot. */
    public void refresh() {
        if (config == null) {
            return;
        }
        long startNs = System.nanoTime();
        try (Connection conn = DriverManager.getConnection(
                config.jdbcUrl(), config.user(), config.password())) {

            Map<String, ShapeGeometry> shapes = loadShapes(conn);
            Map<String, String> trips = loadTrips(conn);

            snapshotRef.set(new StaticSnapshot(
                    Collections.unmodifiableMap(trips),
                    Collections.unmodifiableMap(shapes)));

            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            LOG.info(
                    "Loaded static GTFS snapshot: {} shapes, {} trips ({} ms)",
                    shapes.size(),
                    trips.size(),
                    elapsedMs);
        } catch (Exception e) {
            LOG.warn(
                    "Failed to refresh static GTFS shapes from {} (keeping previous snapshot): {}",
                    config.jdbcUrl(),
                    e.getMessage());
        }
    }

    private static Map<String, ShapeGeometry> loadShapes(Connection conn) throws Exception {
        Map<String, ShapeGeometry> shapes = new HashMap<>();
        WKBReader wkbReader = new WKBReader();

        try (PreparedStatement stmt = conn.prepareStatement(SHAPES_SQL);
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                String agencyId = rs.getString(1);
                String shapeId = rs.getString(2);
                double lengthM = rs.getDouble(3);
                byte[] wkb = rs.getBytes(4);
                if (wkb == null) {
                    continue;
                }
                Geometry geom = wkbReader.read(wkb);
                if (geom instanceof LineString line) {
                    shapes.put(agencyId + ":" + shapeId, new ShapeGeometry(shapeId, lengthM, line));
                }
            }
        }
        return shapes;
    }

    private static Map<String, String> loadTrips(Connection conn) throws Exception {
        Map<String, String> trips = new HashMap<>();
        try (PreparedStatement stmt = conn.prepareStatement(TRIPS_SQL);
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                String agencyId = rs.getString(1);
                String tripId = rs.getString(2);
                String shapeId = rs.getString(3);
                trips.put(agencyId + ":" + tripId, agencyId + ":" + shapeId);
            }
        }
        return trips;
    }

    @Override
    public void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }
}
