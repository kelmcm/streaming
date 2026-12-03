package com.transit.flink.geo;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.linearref.LengthIndexedLine;

/**
 * Immutable route shape geometry backed by JTS {@link LengthIndexedLine}.
 *
 * <p>Provides in-memory equivalents of PostGIS {@code ST_LineLocatePoint} and
 * {@code ST_LineSubstring} with zero per-event database queries.
 */
public final class ShapeGeometry {

    private final String shapeId;
    private final double lengthM;
    private final LineString geom;
    private final LengthIndexedLine indexedLine;
    private final double planarLength;

    public ShapeGeometry(String shapeId, double lengthM, LineString geom) {
        this.shapeId = shapeId;
        this.lengthM = lengthM;
        this.geom = geom;
        this.indexedLine = new LengthIndexedLine(geom);
        this.planarLength = geom.getLength();
    }

    public String shapeId() {
        return shapeId;
    }

    public double lengthM() {
        return lengthM;
    }

    /**
     * Snap {@code (lon, lat)} to the closest point on this route shape and return its
     * normalized fraction in {@code [0.0, 1.0]} (matching PostGIS {@code ST_LineLocatePoint}).
     */
    public double locateFraction(double lon, double lat) {
        if (planarLength <= 0.0) {
            return 0.0;
        }
        double index = indexedLine.project(new Coordinate(lon, lat));
        return Math.max(0.0, Math.min(1.0, index / planarLength));
    }

    /**
     * Extract {@code [[lon, lat], ...]} coordinates along {@code [startFrac, endFrac]}
     * (matching PostGIS {@code ST_LineSubstring}). Returns {@code null} if fewer than
     * two vertices are produced.
     */
    public double[][] slicePath(double startFrac, double endFrac) {
        if (planarLength <= 0.0 || endFrac <= startFrac) {
            return null;
        }
        double startIdx = Math.max(0.0, Math.min(1.0, startFrac)) * planarLength;
        double endIdx = Math.max(0.0, Math.min(1.0, endFrac)) * planarLength;
        Geometry sub = indexedLine.extractLine(startIdx, endIdx);
        Coordinate[] coords = sub.getCoordinates();
        if (coords.length < 2) {
            return null;
        }
        double[][] result = new double[coords.length][2];
        for (int i = 0; i < coords.length; i++) {
            result[i][0] = coords[i].x;
            result[i][1] = coords[i].y;
        }
        return result;
    }
}
