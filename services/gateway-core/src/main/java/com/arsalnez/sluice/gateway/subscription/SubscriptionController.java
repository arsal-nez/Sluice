package com.arsalnez.sluice.gateway.subscription;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/** FR7 — create / list / delete the Webex webhooks for a tenant. */
@RestController
@RequestMapping("/api/tenants/{tenant}/subscriptions")
@Tag(name = "Subscriptions", description = "Manage Webex webhooks per tenant")
public class SubscriptionController {

    private final SubscriptionService service;

    public SubscriptionController(SubscriptionService service) {
        this.service = service;
    }

    public record CreateSubscriptionRequest(
            @NotBlank String resource,
            @NotBlank String event,
            String filter) {}

    @PostMapping
    @Operation(summary = "Create a subscription (provisions a Webex webhook)")
    public ResponseEntity<Subscription> create(@PathVariable String tenant,
                                               @org.springframework.web.bind.annotation.RequestBody
                                               @jakarta.validation.Valid CreateSubscriptionRequest req) {
        Subscription s = service.create(tenant, req.resource(), req.event(), req.filter());
        return ResponseEntity.status(HttpStatus.CREATED).body(s);
    }

    @GetMapping
    @Operation(summary = "List a tenant's subscriptions")
    public List<Subscription> list(@PathVariable String tenant) {
        return service.list(tenant);
    }

    @DeleteMapping("/{id}")
    @Operation(summary = "Delete a subscription (removes the Webex webhook)")
    public ResponseEntity<Void> delete(@PathVariable String tenant, @PathVariable String id) {
        service.delete(tenant, id);
        return ResponseEntity.noContent().build();
    }
}
