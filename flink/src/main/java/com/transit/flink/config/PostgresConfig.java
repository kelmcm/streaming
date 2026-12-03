package com.transit.flink.config;

import java.io.Serializable;

/**
 * Serializable Postgres connection parameters passed from {@code VehiclePositionEnrichmentJob}
 * to TaskManager operators. Supports both {@code POSTGRES_*} (Docker Compose) and
 * standard libpq {@code PG*} (Heap {@code db-operator}) environment variables.
 */
public record PostgresConfig(String jdbcUrl, String user, String password) implements Serializable {

    public static PostgresConfig fromEnv() {
        String host = firstNonBlank(System.getenv("POSTGRES_HOST"), System.getenv("PGHOST"), "localhost");
        String port = firstNonBlank(System.getenv("POSTGRES_PORT"), System.getenv("PGPORT"), "5432");
        String db = requireEnv("POSTGRES_DB", "PGDATABASE");
        String user = requireEnv("POSTGRES_USER", "PGUSER");
        String password = requireEnv("POSTGRES_PASSWORD", "PGPASSWORD");

        String jdbcUrl = String.format("jdbc:postgresql://%s:%s/%s", host, port, db);
        return new PostgresConfig(jdbcUrl, user, password);
    }

    private static String firstNonBlank(String... candidates) {
        for (String c : candidates) {
            if (c != null && !c.isBlank()) {
                return c;
            }
        }
        return null;
    }

    private static String requireEnv(String primary, String fallback) {
        String value = firstNonBlank(System.getenv(primary), System.getenv(fallback));
        if (value == null) {
            throw new IllegalStateException(
                    "Missing required environment variable " + primary + " (or " + fallback + ")");
        }
        return value;
    }

    @Override
    public String toString() {
        return "PostgresConfig[jdbcUrl=" + jdbcUrl + ", user=" + user + ", password=***]";
    }
}
