package com.arsalnez.sluice.gateway.replay;

import com.arsalnez.sluice.gateway.web.ResourceNotFoundException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** FR8 — re-emit events from a Kafka offset or timestamp. */
@RestController
@RequestMapping("/api/tenants/{tenant}/replay")
@Tag(name = "Replay", description = "Re-emit a range of events from Kafka")
public class ReplayController {

    private final ReplayService service;

    public ReplayController(ReplayService service) {
        this.service = service;
    }

    @PostMapping
    @Operation(summary = "Start a replay job (returns 202 with a job id)")
    public ResponseEntity<ReplayJob> start(@PathVariable String tenant,
                                           @Valid @RequestBody ReplayRequest req) {
        ReplayJob job = service.start(tenant, req);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(job);
    }

    @GetMapping("/{jobId}")
    @Operation(summary = "Get the status of a replay job")
    public ReplayJob status(@PathVariable String tenant, @PathVariable String jobId) {
        return service.get(tenant, jobId)
                .orElseThrow(() -> new ResourceNotFoundException("replay job " + jobId + " not found"));
    }
}
