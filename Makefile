COMPOSE := docker compose -f docker/docker-compose.yml
PY := .venv/bin/python
IN_NET := docker run --rm --network infergate_default -e GATEWAY_URL=http://gateway:8080 -e KEYS_FILE=/k/keys.json \
          -v "$(CURDIR)/.keys.json:/k/keys.json:ro" -v "$(CURDIR)/scripts:/app/scripts:ro" infergate:dev

.PHONY: install proto lint test up down seed smoke load load-ws canary bad-canary kind-up kind-smoke kind-down

install:            ## Python env with dev tools
	uv venv -p 3.11 .venv && uv pip install -p .venv -e '.[dev]'

proto:              ## Regenerate gRPC stubs
	$(PY) -m grpc_tools.protoc -Iproto --python_out=infergate/proto --pyi_out=infergate/proto \
	  --grpc_python_out=infergate/proto proto/inference.proto
	sed -i.bak 's/^import inference_pb2 as/from . import inference_pb2 as/' infergate/proto/inference_pb2_grpc.py && rm infergate/proto/*.bak

lint:
	.venv/bin/ruff check infergate tests scripts

test:               ## Unit tests (no services needed)
	.venv/bin/pytest -q

up:                 ## Full stack: gateway, workers, Redis, Postgres, Kafka, ClickHouse, Prometheus, Grafana, Jaeger
	$(COMPOSE) up -d --build --wait gateway

down:
	$(COMPOSE) down

seed:               ## Dev API keys into .keys.json
	$(PY) scripts/create_key.py --seed

smoke:              ## End-to-end checks against the running stack
	$(PY) scripts/smoke.py

load:               ## HTTP load from inside the Docker network
	$(IN_NET) python scripts/loadtest.py --procs 6 --concurrency 60 --duration 20

load-ws:            ## 200 concurrent WebSocket streams
	$(IN_NET) python scripts/loadtest.py --mode ws --procs 4 --concurrency 200 --duration 20

canary:             ## Progressive rollout 5 -> 25 -> 50 -> 100% under load, judged by Prometheus
	$(IN_NET) python scripts/loadtest.py --procs 2 --concurrency 16 --duration 80 --key-pool rollout_keys & \
	  sleep 5; $(PY) scripts/canary_controller.py --hold 15 --window 15s; wait

bad-canary:         ## Redeploy the canary failing 30% of calls (then `make canary` rolls it back)
	CANARY_FAIL_RATE=0.3 $(COMPOSE) up -d worker-canary

kind-up:            ## Local Kubernetes: kind cluster + manifests
	kind create cluster --config deploy/kind-cluster.yaml --wait 120s
	kind load docker-image infergate:dev --name infergate
	kubectl --context kind-infergate apply -k deploy/k8s/overlays/kind
	kubectl --context kind-infergate -n infergate rollout status deploy/gateway --timeout=180s

kind-down:
	kind delete cluster --name infergate
