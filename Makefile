.DEFAULT_GOAL := setup

.PHONY: setup up db-up migrate test test-constraints db-down

setup:
	bash scripts/setup.sh

up: setup
	$(MAKE) db-up
	$(MAKE) migrate

db-up:
	bash scripts/db.sh up

migrate:
	bash scripts/db.sh migrate

test:
	bash scripts/db.sh test

test-constraints:
	bash scripts/db.sh test-constraints

db-down:
	bash scripts/db.sh down
