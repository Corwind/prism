MODULE := prism
BINARY := bin/prism
GO := go
GOFLAGS := -trimpath

.PHONY: build test test-short lint run clean fmt vet docker mod-tidy coverage all

build:
	$(GO) build $(GOFLAGS) -o $(BINARY) ./cmd/prism

run: build
	./$(BINARY)

test:
	$(GO) test -race -count=1 -coverprofile=coverage.out ./...

test-short:
	$(GO) test -short -race ./...

coverage: test
	$(GO) tool cover -html=coverage.out -o coverage.html

lint:
	$(GO) tool -modfile=tools/go.mod golangci-lint run ./...

fmt:
	$(GO) fmt ./...

vet:
	$(GO) vet ./...

clean:
	rm -rf bin/ coverage.out coverage.html

docker:
	docker build -t prism:latest .

mod-tidy:
	$(GO) mod tidy

all: fmt vet test build
