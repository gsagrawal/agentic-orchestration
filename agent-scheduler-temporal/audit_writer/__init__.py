"""The audit writer: a separate service that reads audit events from a stream and stores them in Postgres.

The executor only publishes (see audit/); this service is the only writer of the audit store. See
docs/database-design.md (DB-1, DB-2). It never takes part in a tool call: if it is down or slow, events wait in the stream.
"""
