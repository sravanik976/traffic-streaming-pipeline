export AWS_ACCESS_KEY_ID ?= test
export AWS_SECRET_ACCESS_KEY ?= test
export AWS_REGION ?= us-east-1

LOCALSTACK = AWS_ENDPOINT_URL=http://localhost:4566

.PHONY: up down setup produce stream stream-aws backfill report test clean

up:
	docker compose up -d

down:
	docker compose down -v

setup:
	$(LOCALSTACK) python infra/local_setup.py

# live feed into Kafka; add INCIDENT=I95-NB-0015 to force one
produce:
	python -m producer.producer --sink kafka $(if $(INCIDENT),--incident $(INCIDENT))

# streaming job reading Kafka, lake on local disk, alerts printed to console
stream:
	python -m streaming.job --source kafka --alerts console

# same, but lake in (LocalStack) S3 and alerts in DynamoDB
stream-aws:
	$(LOCALSTACK) python -m streaming.job --source kafka \
		--output s3a://traffic-lake/lake --checkpoints s3a://traffic-lake/checkpoints \
		--alerts dynamodb

# no Kafka needed: write an hour of history to files and process it once
backfill:
	python -m producer.producer --sink files --out ./data/incoming --minutes 60 --incident I95-NB-0015 --seed 1
	python -m streaming.job --source files --input ./data/incoming --available-now --alerts console

report:
	python scripts/lake_report.py --lake ./data/lake

test:
	pytest -q

clean:
	rm -rf data spark-warehouse
