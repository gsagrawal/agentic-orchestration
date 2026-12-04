-- Runs once when the session-log database is first created (docker-entrypoint-initdb.d).
-- DEV passwords only: real environments set their own, out of band.
CREATE ROLE session_log_app LOGIN PASSWORD 'dev-app-password';
CREATE ROLE session_log_retention LOGIN PASSWORD 'dev-retention-password';
