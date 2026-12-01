-- Runs once when the audit database is first created (docker-entrypoint-initdb.d).
-- DEV passwords only: real environments set their own, out of band.
CREATE ROLE audit_writer LOGIN PASSWORD 'dev-writer-password';
CREATE ROLE audit_reader LOGIN PASSWORD 'dev-reader-password';
