package com.github.cainelli.azbench.config;

import javax.sql.DataSource;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;

@Configuration
@Profile("!local")
public class DataSourceConfig {

    @Value("${app.datasource.host}")
    private String host;

    @Value("${app.datasource.reader-host:}")
    private String readerHost;

    @Value("${app.datasource.port:5432}")
    private int port;

    @Value("${app.datasource.database}")
    private String database;

    @Value("${app.datasource.username}")
    private String username;

    @Value("${app.datasource.password}")
    private String password;

    @Bean
    @Primary
    public DataSource dataSource() {
        return createDataSource(host);
    }

    @Bean("readerDataSource")
    public DataSource readerDataSource() {
        String readerTarget = (readerHost != null && !readerHost.isEmpty()) ? readerHost : host;
        return createDataSource(readerTarget);
    }

    private DataSource createDataSource(String serverName) {
        HikariConfig config = new HikariConfig();
        config.setDriverClassName("software.amazon.jdbc.Driver");
        config.setJdbcUrl(buildJdbcUrl(serverName, port, database, "rewriteBatchedInserts=true&defaultRowFetchSize=10000"));
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(100);
        config.setPoolName("benchmark-pool");
        return new HikariDataSource(config);
    }

    public String getHost() { return host; }
    public String getReaderHost() { return (readerHost != null && !readerHost.isEmpty()) ? readerHost : host; }
    public int getPort() { return port; }
    public String getDatabase() { return database; }
    public String getUsername() { return username; }
    public String getPassword() { return password; }

    public static String buildJdbcUrl(String serverName, int port, String database, String extraParams) {
        String url = String.format("jdbc:aws-wrapper:postgresql://%s:%d/%s", serverName, port, database);
        if (extraParams != null && !extraParams.isEmpty()) {
            url += "?" + extraParams;
        }
        return url;
    }
}
