.PHONY: all seed run clean

all: seed run

seed:
	uv run python seed_data.py --out ./data

run:
	uv run python pipeline.py

clean:
	rm -rf data/*.csv
	rm -rf marts/*.csv
	rm -rf checks/quarantine/*.csv
	rm -f checks/report.md
	rm -f warehouse.db