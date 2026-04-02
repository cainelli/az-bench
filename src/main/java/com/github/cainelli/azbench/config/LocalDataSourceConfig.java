package com.github.cainelli.azbench.config;

import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

@Configuration
@Profile("local")
public class LocalDataSourceConfig {

    @Bean("readerDataSource")
    public DataSource readerDataSource(DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder().build();
    }
}
