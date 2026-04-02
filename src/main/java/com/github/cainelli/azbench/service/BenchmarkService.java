package com.github.cainelli.azbench.service;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.cainelli.azbench.config.DataSourceConfig;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyManager;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class BenchmarkService {

    private static final Logger log = LoggerFactory.getLogger(BenchmarkService.class);
    private static final int BATCH_SIZE = 100000;
    private static final int PAYLOAD_SIZE_BYTES = 1024;
    private static final int READ_FETCH_SIZE = 10000;
    private static final int PROGRESS_UPDATE_INTERVAL = 50000;
    private static final String STATIC_PAYLOAD;
    static {
        StringBuilder sb = new StringBuilder(PAYLOAD_SIZE_BYTES);
        for (int i = 0; i < PAYLOAD_SIZE_BYTES; i++) sb.append((char) ('a' + (i % 26)));
        STATIC_PAYLOAD = sb.toString();
    }

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final DataSource dataSource;
    private final DataSource readerDataSource;
    private final PodInfoService podInfoService;
    private final BenchmarkExecutor benchmarkExecutor;
    private final DataSourceConfig dataSourceConfig;
    private final Map<UUID, Boolean> cancelledJobs = new ConcurrentHashMap<>();

    public BenchmarkService(DataSource dataSource,
                            @Qualifier("readerDataSource") DataSource readerDataSource,
                            PodInfoService podInfoService,
                            BenchmarkExecutor benchmarkExecutor,
                            @org.springframework.beans.factory.annotation.Autowired(required = false) DataSourceConfig dataSourceConfig) {
        this.dataSource = dataSource;
        this.readerDataSource = readerDataSource;
        this.podInfoService = podInfoService;
        this.benchmarkExecutor = benchmarkExecutor;
        this.dataSourceConfig = dataSourceConfig;
    }

    public UUID createBenchmarkRequest(double gigabytes, String connectionConfig) {
        UUID requestId = UUID.randomUUID();
        List<String> podNames = podInfoService.getAllPods().stream()
                .map(p -> (String) p.get("podName"))
                .toList();
        String sql = "INSERT INTO benchmark_requests (request_id, gigabytes, target_pods, connection_config) VALUES (?, ?, ?, ?)";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, requestId);
            ps.setDouble(2, gigabytes);
            ps.setArray(3, conn.createArrayOf("text", podNames.toArray(new String[0])));
            ps.setString(4, connectionConfig);
            ps.executeUpdate();
        } catch (Exception e) {
            log.error("Failed to create benchmark request: {}", e.getMessage());
        }
        log.info("Created benchmark request {} for {} GB targeting pods {} config={}", requestId, gigabytes, podNames, connectionConfig);
        return requestId;
    }

    @Scheduled(fixedDelay = 3000, initialDelay = 5000)
    public void pollForRequests() {
        String podName = podInfoService.getPodName();
        String sql = """
            SELECT r.request_id, r.gigabytes, r.connection_config FROM benchmark_requests r
            WHERE (r.target_pods IS NULL OR ? = ANY(r.target_pods))
              AND NOT EXISTS (
                SELECT 1 FROM benchmark_jobs j
                WHERE j.request_id = r.request_id AND j.pod_name = ?
            )
            ORDER BY r.created_at
            """;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, podName);
            ps.setString(2, podName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    UUID requestId = (UUID) rs.getObject("request_id");
                    double gigabytes = rs.getDouble("gigabytes");
                    String connectionConfig = rs.getString("connection_config");
                    log.info("Pod {} picking up benchmark request {} ({} GB, config={})", podName, requestId, gigabytes, connectionConfig);
                    startBenchmarkForRequest(requestId, gigabytes, connectionConfig);
                }
            }
        } catch (Exception e) {
            log.debug("Poll for requests failed: {}", e.getMessage());
        }
    }

    private void startBenchmarkForRequest(UUID requestId, double gigabytes, String connectionConfig) {
        UUID batchId = UUID.randomUUID();
        long totalBytes = (long) (gigabytes * 1024 * 1024 * 1024);
        long totalRows = totalBytes / PAYLOAD_SIZE_BYTES;

        String podName = podInfoService.getPodName();
        String nodeName = podInfoService.getNodeName();
        String podAz = podInfoService.getPodAvailabilityZone();

        DataSource writerDs = dataSource;
        DataSource readerDs = readerDataSource;
        boolean useTempDs = false;

        if (connectionConfig != null && !connectionConfig.isBlank()) {
            if (dataSourceConfig == null) {
                insertJob(batchId, requestId, podName, nodeName, podAz, "unknown", "", totalBytes, totalRows);
                updateJobError(batchId, "Custom connection config not supported in local profile (DataSourceConfig not available)");
                return;
            }
            try {
                JsonNode config = MAPPER.readTree(connectionConfig);
                String writerParams = config.has("writerParams") ? config.get("writerParams").asText() : "";
                String readerParams = config.has("readerParams") ? config.get("readerParams").asText() : "";
                writerDs = createTempDataSource(dataSourceConfig.getHost(), writerParams, "temp-writer-" + batchId.toString().substring(0, 8));
                readerDs = createTempDataSource(dataSourceConfig.getReaderHost(), readerParams, "temp-reader-" + batchId.toString().substring(0, 8));
                useTempDs = true;
            } catch (Exception e) {
                log.error("Failed to create temp datasources for config {}: {}", connectionConfig, e.getMessage());
                insertJob(batchId, requestId, podName, nodeName, podAz, "unknown", "", totalBytes, totalRows);
                updateJobError(batchId, "Failed to create connection with custom config: " + e.getMessage());
                return;
            }
        }

        Map<String, String> writerInfo = queryDbEndpointInfo(writerDs);
        String dbAddr = writerInfo.getOrDefault("addr", "unknown");
        String dbAz = podInfoService.resolveAzByIp(dbAddr);

        insertJob(batchId, requestId, podName, nodeName, podAz, dbAddr, dbAz != null ? dbAz : "", totalBytes, totalRows);
        benchmarkExecutor.executeBenchmark(this, batchId, totalRows, writerDs, readerDs, useTempDs);
    }

    private HikariDataSource createTempDataSource(String serverName, String extraParams, String poolName) {
        String baseParams = "rewriteBatchedInserts=true&defaultRowFetchSize=10000";
        String allParams = (extraParams != null && !extraParams.isBlank())
                ? baseParams + "&" + extraParams : baseParams;

        HikariConfig config = new HikariConfig();
        config.setDriverClassName("software.amazon.jdbc.Driver");
        config.setJdbcUrl(DataSourceConfig.buildJdbcUrl(serverName, dataSourceConfig.getPort(),
                dataSourceConfig.getDatabase(), allParams));
        config.setUsername(dataSourceConfig.getUsername());
        config.setPassword(dataSourceConfig.getPassword());
        config.setMaximumPoolSize(2);
        config.setPoolName(poolName);
        log.info("Creating temp datasource pool '{}': {}", poolName, config.getJdbcUrl());
        return new HikariDataSource(config);
    }

    private Map<String, String> queryDbEndpointInfo(DataSource ds) {
        Map<String, String> info = new LinkedHashMap<>();
        try (Connection conn = ds.getConnection();
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT inet_server_addr() AS addr")) {
                if (rs.next()) info.put("addr", rs.getString("addr"));
            }
            try (ResultSet rs = stmt.executeQuery("SELECT aurora_db_instance_identifier() AS instance_id")) {
                if (rs.next()) info.put("instanceId", rs.getString("instance_id"));
            } catch (Exception e) {
                log.debug("Not Aurora: {}", e.getMessage());
            }
        } catch (Exception e) {
            log.warn("Failed to query DB endpoint info: {}", e.getMessage());
        }
        return info;
    }

    public Map<String, Object> getJob(UUID batchId) {
        String sql = "SELECT * FROM benchmark_jobs WHERE batch_id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, batchId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return rowToMap(rs);
            }
        } catch (Exception e) {
            log.error("Failed to get job {}: {}", batchId, e.getMessage());
        }
        return null;
    }

    public List<Map<String, Object>> getAllJobs() {
        String sql = "SELECT * FROM benchmark_jobs ORDER BY started_at DESC";
        return queryJobs(sql);
    }

    public List<Map<String, Object>> getJobsByRequest(UUID requestId) {
        String sql = "SELECT * FROM benchmark_jobs WHERE request_id = ? ORDER BY pod_name";
        List<Map<String, Object>> result = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, requestId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(rowToMap(rs));
                }
            }
        } catch (Exception e) {
            log.error("Failed to get jobs for request {}: {}", requestId, e.getMessage());
        }
        return result;
    }

    public List<Map<String, Object>> getRequests() {
        String sql = "SELECT * FROM benchmark_requests ORDER BY created_at DESC";
        List<Map<String, Object>> result = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> req = new LinkedHashMap<>();
                req.put("requestId", rs.getObject("request_id").toString());
                req.put("gigabytes", rs.getDouble("gigabytes"));
                String connConfig = rs.getString("connection_config");
                if (connConfig != null) req.put("connectionConfig", connConfig);
                String notes = rs.getString("notes");
                if (notes != null) req.put("notes", notes);
                req.put("createdAt", rs.getTimestamp("created_at").toInstant().toString());
                req.put("jobs", getJobsByRequest((UUID) rs.getObject("request_id")));
                result.add(req);
            }
        } catch (Exception e) {
            log.error("Failed to list requests: {}", e.getMessage());
        }
        return result;
    }

    public void cancelJob(UUID batchId) {
        cancelledJobs.put(batchId, true);
        updateJobStatus(batchId, "CANCELLED", "CANCELLED");
    }

    public void cancelRequest(UUID requestId) {
        List<Map<String, Object>> jobs = getJobsByRequest(requestId);
        for (Map<String, Object> job : jobs) {
            String status = (String) job.get("status");
            if ("RUNNING".equals(status) || "PENDING".equals(status)) {
                UUID batchId = UUID.fromString((String) job.get("batchId"));
                cancelJob(batchId);
            }
        }
    }

    public void updateNotes(UUID requestId, String notes) {
        executeUpdate("UPDATE benchmark_requests SET notes = ? WHERE request_id = ?", notes, requestId);
    }

    public void deleteRequest(UUID requestId) {
        cancelRequest(requestId);
        List<Map<String, Object>> jobs = getJobsByRequest(requestId);
        for (Map<String, Object> job : jobs) {
            UUID batchId = UUID.fromString((String) job.get("batchId"));
            cleanupDataRecords(batchId);
        }
        executeUpdate("DELETE FROM benchmark_jobs WHERE request_id = ?", requestId);
        executeUpdate("DELETE FROM benchmark_requests WHERE request_id = ?", requestId);
        log.info("Deleted benchmark request {} and its jobs", requestId);
    }

    void executeBenchmark(UUID batchId, long totalRows, DataSource writerDs, DataSource readerDs, boolean useTempDs) {
        try {
            updateJobStatus(batchId, "RUNNING", "LATENCY");
            double writerLatency = measureLatency(writerDs);
            double readerLatency = measureLatency(readerDs);
            updateLatencyMetrics(batchId, writerLatency, readerLatency);
            log.info("Benchmark {} latency — writer: {}ms, reader: {}ms", batchId,
                    String.format("%.1f", writerLatency), String.format("%.1f", readerLatency));
            if (cancelledJobs.containsKey(batchId)) return;

            updateJobPhase(batchId, "WRITING");
            executeWritePhase(batchId, totalRows, writerDs);
            if (cancelledJobs.containsKey(batchId)) return;

            updateJobPhase(batchId, "READING");
            executeReadPhase(batchId, readerDs);
            if (cancelledJobs.containsKey(batchId)) return;

            cleanupDataRecords(batchId);
            updateJobFinished(batchId, "COMPLETED", "DONE");
            log.info("Benchmark {} completed", batchId);
        } catch (Exception e) {
            cleanupDataRecords(batchId);
            updateJobError(batchId, e.getMessage());
            log.error("Benchmark {} failed: {}", batchId, e.getMessage(), e);
        } finally {
            if (useTempDs) {
                closeTempDataSource(writerDs);
                closeTempDataSource(readerDs);
            }
        }
    }

    private double measureLatency(DataSource ds) throws Exception {
        try (Connection conn = ds.getConnection()) {
            long total = 0;
            int pings = 5;
            for (int i = 0; i < pings; i++) {
                long start = System.nanoTime();
                try (Statement stmt = conn.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT 1")) {
                    rs.next();
                }
                total += System.nanoTime() - start;
            }
            return TimeUnit.NANOSECONDS.toMillis(total) / (double) pings;
        }
    }

    private void closeTempDataSource(DataSource ds) {
        if (ds instanceof HikariDataSource hds) {
            try {
                log.info("Closing temp datasource pool '{}'", hds.getPoolName());
                hds.close();
            } catch (Exception e) {
                log.warn("Failed to close temp datasource: {}", e.getMessage());
            }
        }
    }

    private void executeWritePhase(UUID batchId, long totalRows, DataSource writerDs) throws Exception {
        Instant writeStart = Instant.now();
        String batchIdStr = batchId.toString();
        String now = new java.sql.Timestamp(System.currentTimeMillis()).toString();

        try (Connection conn = writerDs.getConnection()) {
            PGConnection pgConn = conn.unwrap(PGConnection.class);
            CopyManager copyManager = pgConn.getCopyAPI();

            String copySql = "COPY data_records (batch_id, payload, created_at) FROM STDIN WITH (FORMAT csv)";
            long written = 0;

            while (written < totalRows) {
                if (cancelledJobs.containsKey(batchId)) return;

                long chunkSize = Math.min(BATCH_SIZE, totalRows - written);
                ByteArrayOutputStream buf = new ByteArrayOutputStream((int) chunkSize * (PAYLOAD_SIZE_BYTES + 80));

                for (long j = 0; j < chunkSize; j++) {
                    buf.write(batchIdStr.getBytes(StandardCharsets.UTF_8));
                    buf.write(',');
                    buf.write(STATIC_PAYLOAD.getBytes(StandardCharsets.UTF_8));
                    buf.write(',');
                    buf.write(now.getBytes(StandardCharsets.UTF_8));
                    buf.write('\n');
                }

                copyManager.copyIn(copySql, new ByteArrayInputStream(buf.toByteArray()));
                written += chunkSize;

                if (written % PROGRESS_UPDATE_INTERVAL == 0 || written == totalRows) {
                    updateWriteProgress(batchId, written);
                }
            }
        }

        Duration dur = Duration.between(writeStart, Instant.now());
        double secs = dur.toMillis() / 1000.0;
        double rowsPerSec = secs > 0 ? totalRows / secs : 0;
        double mbPerSec = secs > 0 ? (totalRows * PAYLOAD_SIZE_BYTES) / (1024.0 * 1024 * secs) : 0;
        updateWriteMetrics(batchId, totalRows, rowsPerSec, mbPerSec, dur.toMillis());

        log.info("Benchmark {} write done — {} rows in {}ms ({} rows/s, {} MB/s)",
                batchId, totalRows, dur.toMillis(),
                String.format("%.0f", rowsPerSec), String.format("%.1f", mbPerSec));
    }

    private void executeReadPhase(UUID batchId, DataSource readerDs) throws Exception {
        String sql = "SELECT id, batch_id, payload, created_at FROM data_records WHERE batch_id = ?";
        Instant readStart = Instant.now();
        long count = 0;

        try (Connection conn = readerDs.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            conn.setAutoCommit(false);

            try (Statement infoStmt = conn.createStatement();
                 ResultSet infoRs = infoStmt.executeQuery("SELECT inet_server_addr() AS addr")) {
                if (infoRs.next()) {
                    String readerAddr = infoRs.getString("addr");
                    executeUpdate("UPDATE benchmark_jobs SET read_db_instance_addr = ? WHERE batch_id = ?",
                            readerAddr, batchId);
                }
            } catch (Exception e) {
                log.debug("Could not capture reader instance addr: {}", e.getMessage());
            }
            try (Statement azStmt = conn.createStatement();
                 ResultSet azRs = azStmt.executeQuery("SELECT inet_server_addr() AS addr")) {
                if (azRs.next()) {
                    String readerIp = azRs.getString("addr");
                    String readerAz = podInfoService.resolveAzByIp(readerIp);
                    if (readerAz != null) {
                        executeUpdate("UPDATE benchmark_jobs SET read_db_az = ? WHERE batch_id = ?",
                                readerAz, batchId);
                    }
                }
            } catch (Exception e) {
                log.debug("Could not resolve reader AZ: {}", e.getMessage());
            }
            ps.setObject(1, batchId);
            ps.setFetchSize(READ_FETCH_SIZE);

            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    if (cancelledJobs.containsKey(batchId)) return;
                    rs.getString("payload");
                    count++;
                    if (count % PROGRESS_UPDATE_INTERVAL == 0) {
                        updateReadProgress(batchId, count);
                    }
                }
            }
        }

        Duration dur = Duration.between(readStart, Instant.now());
        double secs = dur.toMillis() / 1000.0;
        double rowsPerSec = secs > 0 ? count / secs : 0;
        double mbPerSec = secs > 0 ? (count * PAYLOAD_SIZE_BYTES) / (1024.0 * 1024 * secs) : 0;
        updateReadMetrics(batchId, count, rowsPerSec, mbPerSec, dur.toMillis());

        log.info("Benchmark {} read done — {} rows in {}ms ({} rows/s, {} MB/s)",
                batchId, count, dur.toMillis(),
                String.format("%.0f", rowsPerSec), String.format("%.1f", mbPerSec));
    }

    public Map<String, Object> getDbSize() {
        Map<String, Object> sizes = new LinkedHashMap<>();
        String sql = """
            SELECT t.tablename AS table_name,
                   pg_total_relation_size(quote_ident(t.tablename)) AS total_bytes,
                   pg_size_pretty(pg_total_relation_size(quote_ident(t.tablename))) AS total_size,
                   COALESCE(s.n_live_tup, 0) AS row_count
            FROM pg_tables t
            LEFT JOIN pg_stat_user_tables s ON s.relname = t.tablename AND s.schemaname = t.schemaname
            WHERE t.schemaname = 'public'
              AND t.tablename IN ('data_records', 'benchmark_jobs', 'benchmark_requests', 'pod_registry')
            ORDER BY pg_total_relation_size(quote_ident(t.tablename)) DESC
            """;
        List<Map<String, Object>> tables = new ArrayList<>();
        long totalBytes = 0;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> table = new LinkedHashMap<>();
                table.put("tableName", rs.getString("table_name"));
                long bytes = rs.getLong("total_bytes");
                table.put("totalBytes", bytes);
                table.put("totalSize", rs.getString("total_size"));
                table.put("rowCount", rs.getLong("row_count"));
                tables.add(table);
                totalBytes += bytes;
            }
        } catch (Exception e) {
            log.error("Failed to get DB size: {}", e.getMessage());
        }

        String dbSizeSql = "SELECT pg_size_pretty(pg_database_size(current_database())) AS db_size, pg_database_size(current_database()) AS db_bytes";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(dbSizeSql);
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                sizes.put("databaseSize", rs.getString("db_size"));
                sizes.put("databaseBytes", rs.getLong("db_bytes"));
            }
        } catch (Exception e) {
            log.error("Failed to get database size: {}", e.getMessage());
        }

        sizes.put("tables", tables);
        sizes.put("appTablesBytes", totalBytes);
        sizes.put("appTablesSize", formatBytes(totalBytes));
        sizes.put("podName", podInfoService.getPodName());
        sizes.put("dbInstanceAddr", podInfoService.getDbInfo().getOrDefault("dbServerAddr", "unknown"));
        return sizes;
    }

    public Map<String, Object> purgeAll() {
        Map<String, Object> result = new LinkedHashMap<>();
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE data_records, benchmark_jobs, benchmark_requests");
            result.put("status", "purged");
            log.info("Purged all benchmark data (TRUNCATE)");
        } catch (Exception e) {
            result.put("error", e.getMessage());
            log.error("Purge failed: {}", e.getMessage());
        }
        cancelledJobs.clear();
        return result;
    }

    private static String formatBytes(long bytes) {
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return String.format("%.1f kB", bytes / 1024.0);
        if (bytes < 1024L * 1024 * 1024) return String.format("%.1f MB", bytes / (1024.0 * 1024));
        return String.format("%.2f GB", bytes / (1024.0 * 1024 * 1024));
    }

    private void cleanupDataRecords(UUID batchId) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "DELETE FROM data_records WHERE batch_id = ?")) {
            ps.setObject(1, batchId);
            int deleted = ps.executeUpdate();
            log.info("Cleaned up {} data_records for batch {}", deleted, batchId);
        } catch (Exception e) {
            log.warn("Failed to cleanup data_records for batch {}: {}", batchId, e.getMessage());
        }
    }

    private void insertJob(UUID batchId, UUID requestId, String podName, String nodeName,
                           String podAz, String dbAddr, String dbAz, long requestedBytes, long totalRows) {
        String sql = """
            INSERT INTO benchmark_jobs (batch_id, request_id, pod_name, node_name, pod_az, db_instance_addr, db_az,
                requested_bytes, total_rows, status, phase)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 'PENDING')
            """;
        executeUpdate(sql, batchId, requestId, podName, nodeName, podAz, dbAddr, dbAz, requestedBytes, totalRows);
    }

    private void updateJobStatus(UUID batchId, String status, String phase) {
        executeUpdate("UPDATE benchmark_jobs SET status = ?, phase = ? WHERE batch_id = ?",
                status, phase, batchId);
    }

    private void updateJobPhase(UUID batchId, String phase) {
        executeUpdate("UPDATE benchmark_jobs SET phase = ? WHERE batch_id = ?", phase, batchId);
    }

    private void updateLatencyMetrics(UUID batchId, double writerLatencyMs, double readerLatencyMs) {
        executeUpdate("UPDATE benchmark_jobs SET writer_latency_ms = ?, reader_latency_ms = ? WHERE batch_id = ?",
                writerLatencyMs, readerLatencyMs, batchId);
    }

    private void updateWriteProgress(UUID batchId, long writtenRows) {
        executeUpdate("UPDATE benchmark_jobs SET written_rows = ? WHERE batch_id = ?",
                writtenRows, batchId);
    }

    private void updateWriteMetrics(UUID batchId, long writtenRows,
                                     double rowsPerSec, double mbPerSec, long durationMs) {
        executeUpdate("""
            UPDATE benchmark_jobs SET written_rows = ?, write_rows_per_second = ?,
                write_mb_per_second = ?, write_duration_ms = ? WHERE batch_id = ?
            """, writtenRows, rowsPerSec, mbPerSec, durationMs, batchId);
    }

    private void updateReadProgress(UUID batchId, long readRows) {
        executeUpdate("UPDATE benchmark_jobs SET read_rows = ? WHERE batch_id = ?",
                readRows, batchId);
    }

    private void updateReadMetrics(UUID batchId, long readRows,
                                    double rowsPerSec, double mbPerSec, long durationMs) {
        executeUpdate("""
            UPDATE benchmark_jobs SET read_rows = ?, read_rows_per_second = ?,
                read_mb_per_second = ?, read_duration_ms = ? WHERE batch_id = ?
            """, readRows, rowsPerSec, mbPerSec, durationMs, batchId);
    }

    private void updateJobFinished(UUID batchId, String status, String phase) {
        executeUpdate("""
            UPDATE benchmark_jobs SET status = ?, phase = ?, completed_at = NOW() WHERE batch_id = ?
            """, status, phase, batchId);
    }

    private void updateJobError(UUID batchId, String error) {
        executeUpdate("""
            UPDATE benchmark_jobs SET status = 'FAILED', error = ?, completed_at = NOW() WHERE batch_id = ?
            """, error, batchId);
    }

    private void executeUpdate(String sql, Object... params) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            ps.executeUpdate();
        } catch (Exception e) {
            log.error("DB update failed: {}", e.getMessage());
        }
    }

    private List<Map<String, Object>> queryJobs(String sql) {
        List<Map<String, Object>> result = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                result.add(rowToMap(rs));
            }
        } catch (Exception e) {
            log.error("Failed to list jobs: {}", e.getMessage());
        }
        return result;
    }

    private Map<String, Object> rowToMap(ResultSet rs) throws Exception {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("batchId", rs.getObject("batch_id").toString());
        Object reqId = rs.getObject("request_id");
        map.put("requestId", reqId != null ? reqId.toString() : null);
        map.put("podName", rs.getString("pod_name"));
        map.put("nodeName", rs.getString("node_name"));
        map.put("podAz", rs.getString("pod_az"));
        map.put("dbInstanceAddr", rs.getString("db_instance_addr"));
        map.put("dbAz", rs.getString("db_az"));
        map.put("readDbInstanceAddr", rs.getString("read_db_instance_addr"));
        map.put("readDbAz", rs.getString("read_db_az"));
        map.put("status", rs.getString("status"));
        map.put("phase", rs.getString("phase"));
        long requestedBytes = rs.getLong("requested_bytes");
        map.put("requestedGB", String.format("%.3f", requestedBytes / (1024.0 * 1024 * 1024)));
        map.put("totalRows", rs.getLong("total_rows"));
        map.put("writtenRows", rs.getLong("written_rows"));
        map.put("readRows", rs.getLong("read_rows"));

        long totalRows = rs.getLong("total_rows");
        long writtenRows = rs.getLong("written_rows");
        long readRows = rs.getLong("read_rows");
        String phase = rs.getString("phase");
        double progress;
        if ("READING".equals(phase) || "DONE".equals(phase)) {
            progress = totalRows > 0 ? 50.0 + (readRows * 50.0) / totalRows : 100;
        } else {
            progress = totalRows > 0 ? (writtenRows * 50.0) / totalRows : 0;
        }
        map.put("progressPercent", String.format("%.1f", progress));

        map.put("writeRowsPerSecond", String.format("%.0f", rs.getDouble("write_rows_per_second")));
        map.put("writeMbPerSecond", String.format("%.1f", rs.getDouble("write_mb_per_second")));
        map.put("writeDurationMs", rs.getLong("write_duration_ms"));
        map.put("readRowsPerSecond", String.format("%.0f", rs.getDouble("read_rows_per_second")));
        map.put("readMbPerSecond", String.format("%.1f", rs.getDouble("read_mb_per_second")));
        map.put("readDurationMs", rs.getLong("read_duration_ms"));
        map.put("writerLatencyMs", String.format("%.1f", rs.getDouble("writer_latency_ms")));
        map.put("readerLatencyMs", String.format("%.1f", rs.getDouble("reader_latency_ms")));
        map.put("startedAt", rs.getTimestamp("started_at").toInstant().toString());
        Timestamp completedAt = rs.getTimestamp("completed_at");
        if (completedAt != null) {
            map.put("completedAt", completedAt.toInstant().toString());
        }
        String error = rs.getString("error");
        if (error != null) {
            map.put("error", error);
        }
        return map;
    }

}
