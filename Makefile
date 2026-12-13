SHELL := /bin/bash
COMPOSE_FILE := docker-compose.yml
INFRA_DIR := infra
TF_VARS := terraform.tfvars.example

.PHONY: up down logs tf-init tf-plan tf-apply tf-destroy test lint

up:
	docker compose -f $(COMPOSE_FILE) up -d --wait

down:
	docker compose -f $(COMPOSE_FILE) down

logs:
	docker compose -f $(COMPOSE_FILE) logs -f localstack

tf-init:
	terraform -chdir=$(INFRA_DIR) init

tf-plan:
	terraform -chdir=$(INFRA_DIR) plan -var-file=$(TF_VARS)

tf-apply:
	terraform -chdir=$(INFRA_DIR) apply -auto-approve -var-file=$(TF_VARS)

tf-destroy:
	terraform -chdir=$(INFRA_DIR) destroy -auto-approve -var-file=$(TF_VARS)

lint:
	terraform -chdir=$(INFRA_DIR) fmt -check -recursive
	terraform -chdir=$(INFRA_DIR) validate

test: lint
	@echo "Infrastructure checks passed."
