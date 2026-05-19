.PHONY: help build run test clean docker-build docker-compose-up docker-compose-down proto gen-grpc

help: ## Show this help message
	@echo 'Usage: make [target]'
	@echo ''
	@echo 'Targets:'
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-30s %s\n", $$1, $$2}'

build: ## Build the Vector server
	go build -o vector .

run: ## Run the Vector server
	./vector

run-dev: ## Run with debug logging
	LOG_LEVEL=debug ./vector

test: ## Run tests
	go test -v -race -coverprofile=coverage.out ./...

coverage: test ## Generate test coverage report
	go tool cover -html=coverage.out -o coverage.html

clean: ## Clean build artifacts
	rm -f vector *.log coverage.out coverage.html
	rm -rf dist/ build/

mod-download: ## Download dependencies
	go mod download
	go mod verify

mod-tidy: ## Tidy dependencies
	go mod tidy

vet: ## Run go vet
	go vet ./...

fmt: ## Format code
	go fmt ./...

lint: ## Run linter (requires golangci-lint)
	golangci-lint run ./...

proto: ## Generate protobuf files (requires protoc)
	protoc --go_out=. --go-grpc_out=. pkg/pb/service.proto

docker-build: ## Build Docker image
	docker build -t mani-s-tiwari/vector:latest .

docker-push: docker-build ## Push Docker image to registry
	docker push mani-s-tiwari/vector:latest

docker-compose-up: ## Start docker-compose stack
	docker-compose up -d

docker-compose-down: ## Stop docker-compose stack
	docker-compose down

docker-compose-logs: ## View docker-compose logs
	docker-compose logs -f

k8s-apply: ## Apply Kubernetes manifests
	kubectl apply -f deployments/kubernetes.yaml

k8s-delete: ## Delete Kubernetes manifests
	kubectl delete -f deployments/kubernetes.yaml

k8s-logs: ## Tail Kubernetes logs
	kubectl logs -n vector -f -l app=vector

k8s-port-forward: ## Port forward to Kubernetes service
	kubectl port-forward -n vector svc/vector-lb 8080:80

chat-client: ## Run chat example client
	go run examples/chat-client/main.go

board-client: ## Run board example client
	go run examples/board-client/main.go

load-test: ## Run load test (100 concurrent clients)
	for i in {1..100}; do \
		go run examples/chat-client/main.go -user user-$$i &\
	done && wait

all: clean mod-download vet fmt build test ## Run all checks and build
