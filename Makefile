.PHONY: up up-graph down bootstrap ingest sync api ui dagster benchmark report test-unit test-integration clean-synthetic

up:
	docker compose up -d postgres minio opensearch qdrant

up-graph:
	docker compose --profile graph up -d postgres minio opensearch qdrant neo4j

down:
	docker compose --profile graph down

bootstrap:
	uv run python scripts/bootstrap_db.py

ingest:
	uv run python scripts/run_full_pipeline.py --max-docs $${MAX_CRAWL_DOCS:-150}

sync:
	uv run python -m pipeline.sync_polyglot --drain

api:
	uv run uvicorn serving.api:app --host 0.0.0.0 --port 8000 --reload

ui:
	uv run streamlit run serving/ui.py --server.port 8501

dagster:
	uv run dagster dev -m pipeline.definitions

benchmark:
	bash scripts/run_all_benchmarks.sh

report:
	uv run python benchmarks/generate_evidence_report.py

test-unit:
	uv run pytest tests/ -v -m "not integration"

test-integration:
	uv run pytest tests/ -v -m "integration"

clean-synthetic:
	uv run python benchmarks/scale_corpus.py --cleanup
