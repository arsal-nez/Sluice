package com.arsalnez.sluice.gateway.ingest;

/** Outcome of an ingest attempt, mapped to an HTTP status by the controller. */
public enum IngestResult {
    ACCEPTED,          // verified + enqueued           -> 202
    DUPLICATE,         // known delivery, acked as no-op -> 202
    INVALID_SIGNATURE, // signature/secret check failed  -> 401
    BAD_REQUEST        // unparseable after verification  -> 400
}
