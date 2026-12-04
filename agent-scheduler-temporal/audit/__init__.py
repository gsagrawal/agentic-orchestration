"""The audit pipeline: events are published to a stream and a separate service stores them.

See docs/database-design.md (DB-1, DB-2). The executor depends on the AuditPublisher interface only; the
implementation behind it (a file fake, Kafka) is chosen where the worker starts.
"""
