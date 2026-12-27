package com.timetravel.replay.config;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.output.MigrateResult;

import javax.sql.DataSource;
import java.util.Objects;

/**
 * Configures and runs Flyway schema migrations against the application {@link DataSource}.
 */
public final class DatabaseMigration {

    public static final String DEFAULT_MIGRATION_LOCATION = "classpath:db/migration";

    private DatabaseMigration() {
    }

    /**
     * Builds a {@link Flyway} instance configured to run migrations from
     * {@value #DEFAULT_MIGRATION_LOCATION} against the supplied {@link DataSource}.
     */
    public static Flyway configure(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        return Flyway.configure()
                .dataSource(dataSource)
                .locations(DEFAULT_MIGRATION_LOCATION)
                .load();
    }

    /**
     * Applies all pending Flyway migrations against the supplied {@link DataSource}.
     */
    public static MigrateResult migrate(DataSource dataSource) {
        return configure(dataSource).migrate();
    }
}
