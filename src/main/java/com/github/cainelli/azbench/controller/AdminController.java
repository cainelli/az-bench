package com.github.cainelli.azbench.controller;

import com.github.cainelli.azbench.service.BenchmarkService;
import com.github.cainelli.azbench.service.PodInfoService;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseBody;

@Controller
public class AdminController {

    private final BenchmarkService benchmarkService;
    private final PodInfoService podInfoService;

    public AdminController(BenchmarkService benchmarkService, PodInfoService podInfoService) {
        this.benchmarkService = benchmarkService;
        this.podInfoService = podInfoService;
    }

    @GetMapping("/")
    public String admin() {
        return "admin";
    }

    @GetMapping("/api/pod-info")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> podInfo() {
        return ResponseEntity.ok(podInfoService.getFullInfo());
    }

    @GetMapping("/api/pods")
    @ResponseBody
    public ResponseEntity<List<Map<String, Object>>> allPods() {
        return ResponseEntity.ok(podInfoService.getAllPods());
    }

    @PostMapping("/api/benchmark")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> startBenchmark(@RequestBody BenchmarkRequest request) {
        if (request.gigabytes() <= 0) {
            return ResponseEntity.badRequest().body(Map.of("error", "gigabytes must be > 0"));
        }
        UUID requestId = benchmarkService.createBenchmarkRequest(request.gigabytes(), request.connectionConfig());
        return ResponseEntity.ok(Map.of(
                "requestId", requestId.toString(),
                "gigabytes", request.gigabytes(),
                "message", "Benchmark request created — all pods will pick it up"
        ));
    }

    @GetMapping("/api/benchmarks")
    @ResponseBody
    public ResponseEntity<List<Map<String, Object>>> getRequests() {
        return ResponseEntity.ok(benchmarkService.getRequests());
    }

    @DeleteMapping("/api/benchmark/{requestId}")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> cancelRequest(@PathVariable UUID requestId) {
        benchmarkService.cancelRequest(requestId);
        return ResponseEntity.ok(Map.of("status", "cancelling", "requestId", requestId.toString()));
    }

    @DeleteMapping("/api/benchmark/{requestId}/delete")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> deleteRequest(@PathVariable UUID requestId) {
        benchmarkService.deleteRequest(requestId);
        return ResponseEntity.ok(Map.of("status", "deleted", "requestId", requestId.toString()));
    }

    @PostMapping("/api/benchmark/{requestId}/notes")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> updateNotes(@PathVariable UUID requestId,
                                                            @RequestBody Map<String, String> body) {
        benchmarkService.updateNotes(requestId, body.get("notes"));
        return ResponseEntity.ok(Map.of("status", "updated", "requestId", requestId.toString()));
    }

    @GetMapping("/api/db-size")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> dbSize() {
        return ResponseEntity.ok(benchmarkService.getDbSize());
    }

    @PostMapping("/api/purge")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> purge() {
        return ResponseEntity.ok(benchmarkService.purgeAll());
    }

    public record BenchmarkRequest(double gigabytes, String connectionConfig) {}
}
