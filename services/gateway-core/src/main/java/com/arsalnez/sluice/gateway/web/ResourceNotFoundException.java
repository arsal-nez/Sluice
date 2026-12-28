package com.arsalnez.sluice.gateway.web;

/** Thrown when a requested resource (e.g. a subscription or replay job) does not exist. */
public class ResourceNotFoundException extends RuntimeException {
    public ResourceNotFoundException(String message) {
        super(message);
    }
}
