BIN := bin/cosmoscope

.PHONY: build test fmt vet lint clean doctor analyze

build:
	go build -o $(BIN) ./cmd/cosmoscope

test:
	go test ./...

fmt:
	gofmt -w ./cmd ./internal

vet:
	go vet ./...

lint: fmt vet test

doctor: build
	./$(BIN) doctor

analyze: build
	./$(BIN) analyze -w workloads/example.yaml

clean:
	rm -rf bin
