package com.transit.flink.geo;

import com.transit.flink.config.PostgresConfig;
import com.transit.flink.model.RouteInfo;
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
            "SELECT agency_id, trip_id, shape_id, direction_id FROM trips WHERE shape_id IS NOT NULL OR direction_id IS NOT NULL";

    private static final String ROUTES_SQL = """
            SELECT
                r.agency_id,
                r.route_id,
                r.route_short_name,
                COALESCE(t_name.translation, r.route_long_name) AS route_long_name,
                r.route_type,
                r.route_color,
                COALESCE(t_desc.translation, r.route_desc) AS route_desc
            FROM routes r
                LEFT JOIN translations t_name
                  ON t_name.agency_id = r.agency_id
                 AND t_name.table_name = 'routes'
                 AND t_name.field_name = 'route_long_name'
                 AND t_name.language = 'en'
                 AND t_name.record_id = r.route_id
                LEFT JOIN translations t_desc
                  ON t_desc.agency_id = r.agency_id
                 AND t_desc.table_name = 'routes'
                 AND t_desc.field_name = 'route_desc'
                 AND t_desc.language = 'en'
                 AND t_desc.record_id = r.route_id
            """;

    private static final String DIRECTIONS_SQL = """
            SELECT
                d.agency_id,
                d.route_id,
                d.direction_id,
                COALESCE(t_dir.translation, d.direction) AS direction
            FROM directions d
                LEFT JOIN translations t_dir
                  ON t_dir.agency_id = d.agency_id
                 AND t_dir.table_name = 'directions'
                 AND t_dir.field_name = 'direction'
                 AND t_dir.language = 'en'
                 AND t_dir.record_id = d.route_direction_id
            WHERE d.direction_id IS NOT NULL
            """;

    public record TripRef(String shapeKey, Integer directionId) {}

    public record StaticSnapshot(
            Map<String, TripRef> trips,
            Map<String, ShapeGeometry> shapes,
            Map<String, RouteInfo> routes,
            Map<String, String> directions) {

        public static final StaticSnapshot EMPTY = new StaticSnapshot(
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap());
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
        TripRef trip = snap.trips().get(agencyId + ":" + tripId);
        if (trip == null || trip.shapeKey() == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(snap.shapes().get(trip.shapeKey()));
    }

    /** Look up static {@code direction_id} for {@code (agencyId, tripId)}. */
    public Optional<Integer> lookupDirectionId(String agencyId, String tripId) {
        if (agencyId == null || tripId == null) {
            return Optional.empty();
        }
        TripRef trip = snapshotRef.get().trips().get(agencyId + ":" + tripId);
        return trip != null ? Optional.ofNullable(trip.directionId()) : Optional.empty();
    }

    /** Look up static route metadata for {@code (agencyId, routeId)}. */
    public Optional<RouteInfo> lookupRoute(String agencyId, String routeId) {
        if (agencyId == null || routeId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(snapshotRef.get().routes().get(agencyId + ":" + routeId));
    }

    /** Look up translated direction label (e.g. "North", "East") for {@code (agencyId, routeId, directionId)}. */
    public Optional<String> lookupDirection(String agencyId, String routeId, Integer directionId) {
        if (agencyId == null || routeId == null || directionId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(
                snapshotRef.get().directions().get(agencyId + ":" + routeId + ":" + directionId));
    }

    /** Reload shapes, trip mappings, routes, and directions from Postgres, atomically swapping the snapshot. */
    public void refresh() {
        if (config == null) {
            return;
        }
        long startNs = System.nanoTime();
        try (Connection conn = DriverManager.getConnection(
                config.jdbcUrl(), config.user(), config.password())) {

            Map<String, ShapeGeometry> shapes = loadShapes(conn);
            Map<String, TripRef> trips = loadTrips(conn);
            Map<String, RouteInfo> routes = loadRoutes(conn);
            Map<String, String> directions = loadDirections(conn);

            snapshotRef.set(new StaticSnapshot(
                    Collections.unmodifiableMap(trips),
                    Collections.unmodifiableMap(shapes),
                    Collections.unmodifiableMap(routes),
                    Collections.unmodifiableMap(directions)));

            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            LOG.info(
                    "Loaded static GTFS snapshot: {} shapes, {} trips, {} routes, {} directions ({} ms)",
                    shapes.size(),
                    trips.size(),
                    routes.size(),
                    directions.size(),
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

    private static Map<String, TripRef> loadTrips(Connection conn) throws Exception {
        Map<String, TripRef> trips = new HashMap<>();
        Map<String, String> shapeKeyPool = new HashMap<>();
        try (PreparedStatement stmt = conn.prepareStatement(TRIPS_SQL);
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                String agencyId = rs.getString(1);
                String tripId = rs.getString(2);
                String shapeId = blankToNull(rs.getString(3));
                Object rawDir = rs.getObject(4);
                Integer directionId = (rawDir instanceof Number n) ? n.intValue() : null;
                String shapeKey = shapeId != null
                        ? shapeKeyPool.computeIfAbsent(agencyId + ":" + shapeId, k -> k)
                        : null;
                trips.put(agencyId + ":" + tripId, new TripRef(shapeKey, directionId));
            }
        }
        return trips;
    }

    private static Map<String, String> loadDirections(Connection conn) throws Exception {
        Map<String, String> directions = new HashMap<>();
        try (PreparedStatement stmt = conn.prepareStatement(DIRECTIONS_SQL);
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                String agencyId = rs.getString(1);
                String routeId = rs.getString(2);
                Object rawDir = rs.getObject(3);
                String label = blankToNull(rs.getString(4));
                if (rawDir instanceof Number n && label != null) {
                    directions.put(agencyId + ":" + routeId + ":" + n.intValue(), label);
                }
            }
        }
        return directions;
    }

    private static Map<String, RouteInfo> loadRoutes(Connection conn) throws Exception {
        Map<String, RouteInfo> routes = new HashMap<>();
        try (PreparedStatement stmt = conn.prepareStatement(ROUTES_SQL);
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                String agencyId = rs.getString(1);
                String routeId = rs.getString(2);
                String shortName = blankToNull(rs.getString(3));
                String longName = blankToNull(rs.getString(4));
                Object rawType = rs.getObject(5);
                Integer routeType = (rawType instanceof Number n) ? n.intValue() : null;
                String color = formatHexColor(rs.getString(6));
                String desc = blankToNull(rs.getString(7));
                routes.put(
                        agencyId + ":" + routeId,
                        new RouteInfo(shortName, longName, routeType, color, desc));
            }
        }
        return routes;
    }

    private static String blankToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static String formatHexColor(String color) {
        String trimmed = blankToNull(color);
        if (trimmed == null) {
            return null;
        }
        return trimmed.startsWith("#") ? trimmed : "#" + trimmed;
    }

    @Override
    public void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }
}
