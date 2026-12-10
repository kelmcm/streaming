package com.transit.flink.model;

/**
 * Static GTFS route metadata loaded from the Postgres {@code routes} table.
 */
public record RouteInfo(
        String shortName,
        String longName,
        Integer routeType,
        String color,
        String desc) {}
