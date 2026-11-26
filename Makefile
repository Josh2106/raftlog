.PHONY: all build test race soak bench lint fmt mutation cluster cluster-status cluster-stop clean

all: lint test build

build:
	go build -o bin/ ./cmd/raftkv ./cmd/raftkvctl

test:
	go test -count=1 ./...

# Requires cgo (a C compiler) on Windows.
race:
	go test -race -count=1 ./...

# Run every randomized simulator test with 200 seeds instead of 5.
soak:
	RAFTLOG_SEEDS=200 go test -count=1 ./sim/

bench:
	go test -run='^$$' -bench=. -benchtime=3s ./raft/ ./sim/

lint:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run make fmt" && exit 1)
	go vet ./...
	staticcheck ./...

fmt:
	gofmt -w .

# Break safety rules one at a time and check the tests notice.
mutation:
	scripts/mutation.sh

cluster:
	scripts/cluster.sh start 3

cluster-status:
	scripts/cluster.sh status

cluster-stop:
	scripts/cluster.sh stop

clean:
	scripts/cluster.sh clean
	rm -rf bin
