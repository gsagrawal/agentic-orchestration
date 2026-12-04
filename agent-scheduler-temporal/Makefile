.PHONY: db-start db-stop db-migrate purge-session-log audit-db-migrate audit-partitions audit-writer-start audit-writer-stop kafka-start test-kafka test test-integration demo demo-single demo-hitl demo-reject demo-stop demo-messages demo-kill demo-zombie demo-hang demo-waiting demo-active bench \
	servers-start servers-stop temporal-start temporal-stop executor-start executor-stop manager-start manager-stop

# Python to use: the project's .venv if there is one.
PY := $(shell [ -x .venv/bin/python ] && echo .venv/bin/python || echo python3)
RUN := .run

# Unit tests: tool service, workflow and API in the Temporal test environment (time skipping).
test:
	$(PY) -m pytest -q -m 'not integration'

# Needs the Temporal dev server and real worker processes (kill -9, zombie, chaos). About 3 minutes.
test-integration:
	$(PY) -m pytest -q -m integration

# ---- servers -------------------------------------------------------------------------------------
# Each one runs in the background. Its pid is kept in .run/<name>.pid and its output in .run/<name>.log.

# start: run a command in the background unless it is already running. usage: $(call start,name,command)
define start
	@mkdir -p $(RUN)
	@if [ -f $(RUN)/$(1).pid ] && kill -0 $$(cat $(RUN)/$(1).pid) 2>/dev/null; then echo "$(1): already running"; \
	else nohup $(2) > $(RUN)/$(1).log 2>&1 & echo $$! > $(RUN)/$(1).pid; echo "$(1): started (log: $(RUN)/$(1).log)"; fi
endef

# stop: stop a server started by `start`. usage: $(call stop,name)
define stop
	@if [ -f $(RUN)/$(1).pid ] && kill $$(cat $(RUN)/$(1).pid) 2>/dev/null; then \
		for i in $$(seq 1 60); do kill -0 $$(cat $(RUN)/$(1).pid) 2>/dev/null || break; sleep 0.5; done; echo "$(1): stopped"; \
	else echo "$(1): not running"; fi
endef

# Temporal dev server on localhost:7233 (the temporalio package downloads it the first time; allow a minute).
temporal-start:
	$(call start,temporal,$(PY) -m scripts.temporal_server)
	@$(PY) -m scripts.wait_for_port 7233
	@echo "temporal: UI at http://localhost:8233"
temporal-stop:
	$(call stop,temporal)

# The agent executor (a Temporal worker) with default settings. Its fake tool files go under .run/data.
executor-start:
	$(call start,executor,$(PY) -m agent_executor.main)
executor-stop:
	$(call stop,executor)

# The session manager HTTP API on http://127.0.0.1:8000. API docs (Swagger UI): http://127.0.0.1:8000/docs
manager-start:
	$(call start,manager,$(PY) -m session_manager.main)
	@$(PY) -m scripts.wait_for_port 8000
	@echo "manager: API docs at http://127.0.0.1:8000/docs"
manager-stop:
	$(call stop,manager)

servers-start: temporal-start executor-start manager-start
servers-stop: manager-stop executor-stop temporal-stop

# ---- demos ---------------------------------------------------------------------------------------
# Start the three servers (if not already running), run the client script (real HTTP calls, then checks).
# The servers are left running; stop them with `make servers-stop`.
# The exit code is the script's: 0 if every check passed.

# One session that runs to the end on its own.
demo-single:
	@$(MAKE) --no-print-directory servers-start
	@sleep 2
	@$(PY) -m scripts.demo run; rc=$$?; echo "servers left running; stop them with: make servers-stop"; exit $$rc

# One session that stops to ask a human, and carries on after the reply (human in the loop).
demo-hitl:
	@$(MAKE) --no-print-directory servers-start
	@sleep 2
	@$(PY) -m scripts.demo hitl; rc=$$?; echo "servers left running; stop them with: make servers-stop"; exit $$rc

# The same, for the other things a human or client can do to a waiting session.
demo-reject:
	@$(MAKE) --no-print-directory servers-start
	@sleep 2
	@$(PY) -m scripts.demo reject; rc=$$?; echo "servers left running; stop them with: make servers-stop"; exit $$rc
demo-stop:
	@$(MAKE) --no-print-directory servers-start
	@sleep 2
	@$(PY) -m scripts.demo stop; rc=$$?; echo "servers left running; stop them with: make servers-stop"; exit $$rc
demo-messages:
	@$(MAKE) --no-print-directory servers-start
	@sleep 2
	@$(PY) -m scripts.demo messages; rc=$$?; echo "servers left running; stop them with: make servers-stop"; exit $$rc

# Live failure demos. Each needs only Temporal and starts its own workers (see scripts/demo.py).
# Kill a worker mid tool call; the other worker takes the session over.
demo-kill: temporal-start
	@$(PY) -m scripts.demo kill
# Freeze a worker (kill -STOP) mid tool call, let another finish, wake it: its late write is rejected.
demo-zombie: temporal-start
	@$(PY) -m scripts.demo zombie
# Code that never ends: the tool call hits its timeout, the model is told, the session carries on.
demo-hang: temporal-start
	@$(PY) -m scripts.demo hang
# 500 sessions waiting for a human cost nothing; answer one.
demo-waiting: temporal-start
	@$(PY) -m scripts.demo waiting
# 500 sessions all making tool calls at once (each a 1 s fake tool), on two executors.
demo-active: temporal-start
	@$(PY) -m scripts.demo active

# `make demo`: every demo above, one after the other (about 6 minutes). Keeps going after a failure and lists the failed ones at the end.
DEMOS := demo-single demo-hitl demo-reject demo-stop demo-messages demo-kill demo-zombie demo-hang demo-waiting demo-active
demo:
	@failed=""; for d in $(DEMOS); do \
		echo; echo "################ make $$d"; \
		$(MAKE) --no-print-directory $$d || failed="$$failed $$d"; \
	done; echo; \
	if [ -z "$$failed" ]; then echo "ALL DEMOS PASSED"; else echo "FAILED DEMOS:$$failed"; exit 1; fi

# Throughput and worker-death-to-resume measurements, printed as markdown. Takes several minutes.
bench:
	$(PY) -m scripts.bench

# ---- databases (Docker) ------------------------------------------------------------------------------
# Postgres for the session log on localhost:5433 and for the audit store on localhost:5434. Run `make db-migrate` and
# `make audit-db-migrate` once after the first start.
SESSION_LOG_OWNER_DSN := postgresql://postgres:dev@localhost:5433/session_log
db-start:
	docker compose up -d --wait session-log-db audit-db
db-stop:
	docker compose down
# To run the executor with the session log on, export SESSION_LOG_DSN and SESSION_LOG_KEY first (see README).
db-migrate:
	SESSION_LOG_MIGRATE_DSN=$(SESSION_LOG_OWNER_DSN) $(PY) -m alembic -c agent_executor/session_log/alembic.ini upgrade head
# Deletes sessions past their retention. Needs SESSION_LOG_RETENTION_DSN (the retention role) in the environment.
purge-session-log:
	$(PY) -m agent_executor.session_log.purge

# The audit writer (a separate service): reads the executor's audit file and stores the events in the audit database.
AUDIT_OWNER_DSN := postgresql://postgres:dev@localhost:5434/audit
AUDIT_WRITER_DEFAULT_DSN := postgresql://audit_writer:dev-writer-password@localhost:5434/audit
audit-db-migrate:
	AUDIT_MIGRATE_DSN='$(or $(AUDIT_MIGRATE_DSN),$(AUDIT_OWNER_DSN))' $(PY) -m alembic -c audit_writer/alembic.ini upgrade head
# Creates the next 14 days' partitions of the audit table; run it daily, as the schema owner.
audit-partitions:
	AUDIT_MIGRATE_DSN='$(or $(AUDIT_MIGRATE_DSN),$(AUDIT_OWNER_DSN))' $(PY) -m audit_writer.partitions
# Reads AUDIT_KAFKA_BOOTSTRAP if set, else AUDIT_FAKE_FILE (default .run/audit.jsonl); give the executor the same one. AUDIT_WRITER_DSN
# overrides the database.
audit-writer-start:
	$(call start,audit-writer,env $(if $(AUDIT_KAFKA_BOOTSTRAP),AUDIT_KAFKA_BOOTSTRAP='$(AUDIT_KAFKA_BOOTSTRAP)',AUDIT_FAKE_FILE='$(or $(AUDIT_FAKE_FILE),.run/audit.jsonl)') AUDIT_WRITER_DSN='$(or $(AUDIT_WRITER_DSN),$(AUDIT_WRITER_DEFAULT_DSN))' $(PY) -m audit_writer.main)
audit-writer-stop:
	$(call stop,audit-writer)

# Kafka for the audit stream (Docker): a broker on localhost:9094 and the audit-events topic. Then start the executor and the writer
# with AUDIT_KAFKA_BOOTSTRAP=localhost:9094 (and no AUDIT_FAKE_FILE). Stop everything with `make db-stop`.
kafka-start:
	docker compose up -d --wait kafka
	docker compose --profile tools run --rm kafka-init
# The tests that need a real broker. Needs `make kafka-start` and `make db-start` (the audit database's Postgres, which the writer test uses). It fails,
# rather than skips, if either is missing: a green run must mean every one of them ran.
test-kafka:
	TESTS_NO_SKIP=1 TEST_KAFKA_BOOTSTRAP=localhost:9094 TEST_POSTGRES_ADMIN_DSN='$(AUDIT_OWNER_DSN)' TEST_PG_PASSWORD_AUDIT_WRITER=dev-writer-password TEST_PG_PASSWORD_AUDIT_READER=dev-reader-password $(PY) -m pytest -q tests/audit_writer/test_kafka_integration.py
