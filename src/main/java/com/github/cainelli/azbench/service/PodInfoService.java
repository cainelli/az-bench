package com.github.cainelli.azbench.service;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class PodInfoService {

    private static final Logger log = LoggerFactory.getLogger(PodInfoService.class);

    private final DataSource dataSource;
    private final DataSource readerDataSource;

    @Value("${POD_NAME:unknown}")
    private String podName;

    @Value("${NODE_NAME:unknown}")
    private String nodeName;

    @Value("${AVAILABILITY_ZONE:}")
    private String availabilityZone;

    @Value("${DB_AZ_MAP:}")
    private String dbAzMapRaw;

    private volatile Map<String, String> dbAzMap;

    private volatile Map<String, String> cachedDbInfo;

    private volatile Map<String, String> cachedReaderDbInfo;

    public PodInfoService(DataSource dataSource,
                          @Qualifier("readerDataSource") DataSource readerDataSource) {
        this.dataSource = dataSource;
        this.readerDataSource = readerDataSource;
    }

    public String getPodName() {
        return podName;
    }

    public String getNodeName() {
        return nodeName;
    }

    /**
     * Resolves an IP address to an AZ using the static DB_AZ_MAP (format: "ip1=az1,ip2=az2").
     */
    public String resolveAzByIp(String ip) {
        if (ip == null || ip.isEmpty()) return null;
        if (dbAzMap == null) {
            dbAzMap = new LinkedHashMap<>();
            if (dbAzMapRaw != null && !dbAzMapRaw.isEmpty()) {
                for (String entry : dbAzMapRaw.split(",")) {
                    String[] parts = entry.trim().split("=", 2);
                    if (parts.length == 2) {
                        dbAzMap.put(parts[0].trim(), parts[1].trim());
                    }
                }
            }
            log.info("DB AZ map: {}", dbAzMap);
        }
        return dbAzMap.get(ip);
    }

    public String getPodAvailabilityZone() {
        if (availabilityZone != null && !availabilityZone.isEmpty()) {
            return availabilityZone;
        }
        try {
            var tokenConn = (java.net.HttpURLConnection) new java.net.URL(
                    "http://169.254.169.254/latest/api/token").openConnection();
            tokenConn.setRequestMethod("PUT");
            tokenConn.setRequestProperty("X-aws-ec2-metadata-token-ttl-seconds", "21600");
            tokenConn.setConnectTimeout(1000);
            tokenConn.setReadTimeout(1000);
            String token = new String(tokenConn.getInputStream().readAllBytes());

            var azConn = (java.net.HttpURLConnection) new java.net.URL(
                    "http://169.254.169.254/latest/meta-data/placement/availability-zone").openConnection();
            azConn.setRequestProperty("X-aws-ec2-metadata-token", token);
            azConn.setConnectTimeout(1000);
            azConn.setReadTimeout(1000);
            String az = new String(azConn.getInputStream().readAllBytes());
            availabilityZone = az;
            return az;
        } catch (Exception e) {
            log.debug("Could not detect AZ from IMDS: {}", e.getMessage());
        }
        return "unknown";
    }

    public Map<String, String> getDbInfo() {
        if (cachedDbInfo != null) {
            return cachedDbInfo;
        }
        return refreshDbInfo();
    }

    public Map<String, String> refreshDbInfo() {
        Map<String, String> info = new LinkedHashMap<>();
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {

            try (ResultSet rs = stmt.executeQuery("SELECT inet_server_addr() AS addr, inet_server_port() AS port")) {
                if (rs.next()) {
                    info.put("dbServerAddr", rs.getString("addr"));
                    info.put("dbServerPort", rs.getString("port"));
                }
            }

            try (ResultSet rs = stmt.executeQuery("SELECT aurora_db_instance_identifier() AS instance_id")) {
                if (rs.next()) {
                    info.put("auroraInstanceId", rs.getString("instance_id"));
                }
            } catch (Exception e) {
                info.put("auroraInstanceId", "N/A (not Aurora)");
                log.debug("Not an Aurora instance: {}", e.getMessage());
            }

            String dbIp = info.get("dbServerAddr");
            String dbAz = resolveAzByIp(dbIp);
            if (dbAz != null) {
                info.put("dbAvailabilityZone", dbAz);
            }

        } catch (Exception e) {
            info.put("error", e.getMessage());
            log.warn("Failed to fetch DB info: {}", e.getMessage());
        }
        cachedDbInfo = info;
        return info;
    }

    public Map<String, String> getReaderDbInfo() {
        if (cachedReaderDbInfo != null) {
            return cachedReaderDbInfo;
        }
        Map<String, String> info = new LinkedHashMap<>();
        try (Connection conn = readerDataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT inet_server_addr() AS addr")) {
                if (rs.next()) {
                    info.put("readerDbServerAddr", rs.getString("addr"));
                    String az = resolveAzByIp(rs.getString("addr"));
                    if (az != null) info.put("readerDbAvailabilityZone", az);
                }
            }
            try (ResultSet rs = stmt.executeQuery("SELECT aurora_db_instance_identifier() AS instance_id")) {
                if (rs.next()) info.put("readerAuroraInstanceId", rs.getString("instance_id"));
            } catch (Exception e) {
                log.debug("Reader is not Aurora: {}", e.getMessage());
            }
        } catch (Exception e) {
            log.warn("Failed to fetch reader DB info: {}", e.getMessage());
        }
        cachedReaderDbInfo = info;
        return info;
    }

    public Map<String, Object> getFullInfo() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("podName", podName);
        result.put("nodeName", nodeName);
        result.put("podAvailabilityZone", getPodAvailabilityZone());
        result.putAll(getDbInfo());
        return result;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void registerPod() {
        Map<String, String> dbInfo = getDbInfo();
        Map<String, String> readerInfo = getReaderDbInfo();
        String podAz = getPodAvailabilityZone();
        String sql = """
            INSERT INTO pod_registry (pod_name, node_name, db_server_addr, db_server_port,
                aurora_instance_id, db_availability_zone, pod_availability_zone,
                reader_db_server_addr, reader_aurora_instance_id, reader_db_availability_zone,
                last_heartbeat)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())
            ON CONFLICT (pod_name) DO UPDATE SET
                node_name = EXCLUDED.node_name,
                db_server_addr = EXCLUDED.db_server_addr,
                db_server_port = EXCLUDED.db_server_port,
                aurora_instance_id = EXCLUDED.aurora_instance_id,
                db_availability_zone = EXCLUDED.db_availability_zone,
                pod_availability_zone = EXCLUDED.pod_availability_zone,
                reader_db_server_addr = EXCLUDED.reader_db_server_addr,
                reader_aurora_instance_id = EXCLUDED.reader_aurora_instance_id,
                reader_db_availability_zone = EXCLUDED.reader_db_availability_zone,
                last_heartbeat = NOW()
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, podName);
            ps.setString(2, nodeName);
            ps.setString(3, dbInfo.get("dbServerAddr"));
            ps.setString(4, dbInfo.get("dbServerPort"));
            ps.setString(5, dbInfo.get("auroraInstanceId"));
            ps.setString(6, dbInfo.get("dbAvailabilityZone"));
            ps.setString(7, podAz);
            ps.setString(8, readerInfo.get("readerDbServerAddr"));
            ps.setString(9, readerInfo.get("readerAuroraInstanceId"));
            ps.setString(10, readerInfo.get("readerDbAvailabilityZone"));
            ps.executeUpdate();
            log.info("Registered pod {} (podAZ: {}, writerAZ: {}, readerAZ: {})",
                    podName, podAz, dbInfo.get("dbAvailabilityZone"), readerInfo.get("readerDbAvailabilityZone"));
        } catch (Exception e) {
            log.error("Failed to register pod: {}", e.getMessage());
        }
    }

    @Scheduled(fixedRate = 5000)
    public void heartbeat() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "UPDATE pod_registry SET last_heartbeat = NOW() WHERE pod_name = ?")) {
            ps.setString(1, podName);
            ps.executeUpdate();
        } catch (Exception e) {
            log.debug("Heartbeat update failed: {}", e.getMessage());
        }
        cleanupStalePods();
    }

    @PreDestroy
    public void deregisterPod() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "DELETE FROM pod_registry WHERE pod_name = ?")) {
            ps.setString(1, podName);
            ps.executeUpdate();
            log.info("Deregistered pod {} from pod_registry", podName);
        } catch (Exception e) {
            log.warn("Failed to deregister pod: {}", e.getMessage());
        }
    }

    private void cleanupStalePods() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "DELETE FROM pod_registry WHERE last_heartbeat < NOW() - INTERVAL '10 seconds'")) {
            int deleted = ps.executeUpdate();
            if (deleted > 0) {
                log.info("Cleaned up {} stale pod(s) from registry", deleted);
            }
        } catch (Exception e) {
            log.debug("Stale pod cleanup failed: {}", e.getMessage());
        }
    }

    public List<Map<String, Object>> getAllPods() {
        List<Map<String, Object>> pods = new ArrayList<>();
        String sql = "SELECT * FROM pod_registry ORDER BY pod_name";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> pod = new LinkedHashMap<>();
                pod.put("podName", rs.getString("pod_name"));
                pod.put("nodeName", rs.getString("node_name"));
                pod.put("podAvailabilityZone", rs.getString("pod_availability_zone"));
                pod.put("dbServerAddr", rs.getString("db_server_addr"));
                pod.put("dbServerPort", rs.getString("db_server_port"));
                pod.put("auroraInstanceId", rs.getString("aurora_instance_id"));
                pod.put("dbAvailabilityZone", rs.getString("db_availability_zone"));
                pod.put("readerDbServerAddr", rs.getString("reader_db_server_addr"));
                pod.put("readerAuroraInstanceId", rs.getString("reader_aurora_instance_id"));
                pod.put("readerDbAvailabilityZone", rs.getString("reader_db_availability_zone"));
                pod.put("lastHeartbeat", rs.getTimestamp("last_heartbeat").toInstant().toString());
                pods.add(pod);
            }
        } catch (Exception e) {
            log.error("Failed to list pods: {}", e.getMessage());
        }
        return pods;
    }
}
