# Common commands. `make help` lists them.
SHELL := /bin/bash
COMPOSE := docker compose
NEO4J_PASSWORD ?= pdi-password
CYPHER := $(COMPOSE) exec -T neo4j cypher-shell -u neo4j -p $(NEO4J_PASSWORD) --format plain
KAFKA_BIN := $(COMPOSE) exec -T kafka /opt/kafka/bin
PY := .venv/bin/python

.PHONY: help venv data llm-check up down clean ps logs ingest wait scale ui dlq lag check stats consistency replay record test \
        label graph-stats plots report dokumentace zip exp-quality exp-backpressure exp-duplicates exp-reprocessing

help:            ## list targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-17s %s\n", $$1, $$2}'

venv: .venv/.installed  ## local Python env for scripts and tests

.venv/.installed: services/requirements.txt scripts/data/requirements.txt
	python3 -m venv .venv
	$(PY) -m pip install -q -r services/requirements.txt -r scripts/data/requirements.txt pytest matplotlib
	touch $@

data: venv       ## re-download the CISA corpus and the ATT&CK alias table (both are already in git)
	$(PY) scripts/data/download_cisa.py
	$(PY) scripts/data/download_attack.py

llm-check: venv  ## test the real LLM (REAL_LLM_* in .env) on one chunk; ARGS="--models" lists models
	$(PY) scripts/llm_check.py $(ARGS)

record: venv     ## record real LLM responses for the mock (REAL_LLM_* in .env), e.g. ARGS="--limit 2"
	$(PY) scripts/record_llm.py $(ARGS)

up:              ## build and start the whole system
	$(COMPOSE) up -d --build

down:            ## stop (keeps data)
	$(COMPOSE) --profile tools down

clean:           ## stop and delete all data (topics, graph, stored LLM outputs)
	$(COMPOSE) --profile tools down -v

ps:              ## show services
	$(COMPOSE) ps

logs:            ## follow pipeline logs
	$(COMPOSE) logs -f --tail=50 extractor validator writer

ingest:          ## publish chunks: default only fully recorded reports; ARGS="--report aa23-025a" or ARGS="--limit 10"
	$(COMPOSE) run --rm --build chunker $(or $(ARGS),--recorded)

wait: venv       ## block until every pipeline stage has processed everything (use after ingest)
	$(PY) -c "import sys; sys.path.insert(0, 'experiments'); from lib import Stack; s = Stack(); print(f'pipeline drained after {s.wait_drained():.0f} s'); s.close()"

scale:           ## set the number of extraction workers: make scale N=8
	$(COMPOSE) up -d --no-recreate --scale extractor=$(N)

ui:              ## start Kafka UI on http://localhost:8080
	$(COMPOSE) --profile tools up -d kafka-ui

dlq:             ## print rejected facts
	$(KAFKA_BIN)/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic dlq --from-beginning --timeout-ms 5000 || true

lag:             ## consumer lag of all pipeline stages
	$(KAFKA_BIN)/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups

check:           ## duplicate checks in Neo4j
	$(CYPHER) < queries/duplicates.cypher

consistency:     ## consistency checks in Neo4j
	$(CYPHER) < queries/consistency.cypher

stats:           ## graph statistics
	$(CYPHER) < queries/stats.cypher

replay: venv     ## re-validate all stored LLM output with other rules, no LLM calls: make replay RULES=validator-rules.yaml STRATEGY=in-place|rebuild
	$(PY) experiments/reprocessing.py replay --rules $(or $(RULES),validator-rules.yaml) --strategy $(or $(STRATEGY),in-place)

label: venv      ## label eval/labels.csv interactively, one fact at a time (resumable)
	$(PY) eval/label.py

graph-stats: venv ## graph statistics of the running system -> experiments/results/graph/
	$(PY) experiments/graph_stats.py

plots: venv      ## plots and LaTeX tables for the report from experiments/results -> docs/report/{img,generated}
	$(PY) experiments/plots.py

report: plots    ## build the technical report docs/report/report.pdf (needs latexmk + a TeX distribution)
	cd docs/report && latexmk -pdf -interaction=nonstopmode -halt-on-error report.tex >/dev/null && echo docs/report/report.pdf

dokumentace: report ## copy the built report to ./dokumentace.pdf
	cp docs/report/report.pdf dokumentace.pdf && echo dokumentace.pdf

zip:             ## submission archive xpolom00.zip: every committed file (incl. dokumentace.pdf), nothing ignored
	@git diff --quiet HEAD -- || echo "warning: uncommitted changes are NOT in the zip (commit first)"
	git archive --format=zip --prefix=xpolom00/ -o xpolom00.zip HEAD && echo xpolom00.zip

exp-quality: venv ## experiment: rejection reasons v1/v2, labelling sheet eval/labels.csv, precision (offline, no Docker)
	$(PY) experiments/quality.py $(ARGS)

exp-backpressure: venv ## experiment: throughput and lag vs. extractor replicas and LLM rate limit (resets the stack!)
	$(PY) experiments/backpressure.py $(ARGS)

exp-duplicates: venv ## experiment: idempotency mechanisms x injected crashes (resets the stack!)
	$(PY) experiments/duplicates.py $(ARGS)

exp-reprocessing: venv ## experiment: rules v1 -> v2, rebuild vs. in-place replay (resets the stack!)
	$(PY) experiments/reprocessing.py run $(ARGS)

test: venv       ## unit tests (no Docker needed)
	PYTHONPATH=services $(PY) -m pytest -q tests
