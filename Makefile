.DEFAULT_GOAL := setup

.PHONY: setup db-up migrate test db-down

setup:
	bash scripts/setup.sh

db-up:
	bash scripts/db.sh up

migrate:
	bash scripts/db.sh migrate

test:
	bash scripts/db.sh test

db-down:
	bash scripts/db.sh down
