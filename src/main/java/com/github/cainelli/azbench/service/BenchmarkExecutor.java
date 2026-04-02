package com.github.cainelli.azbench.service;

import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

@Component
public class BenchmarkExecutor {

    @Async
    public void executeBenchmark(BenchmarkService service, UUID batchId, long totalRows,
                                  DataSource writerDs, DataSource readerDs, boolean useTempDs) {
        service.executeBenchmark(batchId, totalRows, writerDs, readerDs, useTempDs);
    }
}
