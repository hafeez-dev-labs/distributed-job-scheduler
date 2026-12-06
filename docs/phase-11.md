# Phase 11 — Queue Visibility Lease Renewal

Queue visibility leases are renewed independently of execution leases. Workers use `WORKER_QUEUE_LEASE_SECONDS` (default 30 seconds) and renew at approximately one-third of the lease duration.

Renewal is conditional on message ID, consumer identity, and an unexpired lease. A failed renewal or renewal-store error cancels processing. A worker that cannot confirm queue ownership does not acknowledge, requeue, or dead-letter the message; it becomes eligible for recovery after the visibility lease expires.

Acknowledgement, immediate and delayed requeue, and dead-letter operations require an active lease held by the same consumer. SQLite persists dead-letter metadata and supports replay into the active queue with a fresh availability timestamp.

Delivery remains at-least-once, not exactly-once. Execution leases remain a separate protection against concurrent execution ownership.

Coverage includes renewal extending visibility, renewal rejection after expiry or ownership transfer, and visibility recovery after the renewed lease expires.
