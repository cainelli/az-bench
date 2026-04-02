package com.github.cainelli.azbench.config;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import org.flywaydb.core.Flyway;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.flyway.FlywayConfigurationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class DatabaseInitializer {

    private static final Logger log = LoggerFactory.getLogger(DatabaseInitializer.class);

    @Value("${app.datasource.host:localhost}")
    private String host;

    @Value("${app.datasource.port:5432}")
    private int port;

    @Value("${app.datasource.database:azbench}")
    private String database;

    @Value("${app.datasource.username:postgres}")
    private String username;

    @Value("${app.datasource.password:postgres}")
    private String password;

    @Bean
    public FlywayConfigurationCustomizer flywayConfigurationCustomizer() {
        return configuration -> createDatabaseIfNotExists();
    }

    private void createDatabaseIfNotExists() {
        String url = String.format("jdbc:postgresql://%s:%d/postgres", host, port);
        try (Connection conn = DriverManager.getConnection(url, username, password);
             Statement stmt = conn.createStatement()) {

            ResultSet rs = stmt.executeQuery(
                    "SELECT 1 FROM pg_database WHERE datname = '" + database.replace("'", "''") + "'");
            if (!rs.next()) {
                log.info("Database '{}' does not exist, creating it", database);
                stmt.execute("CREATE DATABASE \"" + database.replace("\"", "\"\"") + "\"");
                log.info("Database '{}' created successfully", database);
            } else {
                log.info("Database '{}' already exists", database);
            }
        } catch (Exception e) {
            log.warn("Could not auto-create database '{}': {}", database, e.getMessage());
        }
    }
}
