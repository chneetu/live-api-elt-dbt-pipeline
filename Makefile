.PHONY: ingest build test docs clean

ingest:
	python ingestion/fetch_api_data.py --past-days 2
	python ingestion/load_raw_to_warehouse.py

build:
	cd dbt_project && dbt deps --profiles-dir . && dbt build --profiles-dir .

test:
	pytest tests_unit/ -v
	cd dbt_project && dbt test --profiles-dir .

docs:
	cd dbt_project && dbt docs generate --profiles-dir .

clean:
	rm -rf data/ dbt_project/target/ dbt_project/dbt_packages/ dbt_project/logs/
