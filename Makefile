.PHONY: build test vet race acceptance quick clean

build:
	go build -o snapstore ./cmd/snapstore

test:
	go test ./... -count=1

vet:
	go vet ./...

race:
	go test -race ./... -count=1

quick:
	python3 scripts/acceptance.py --quick

acceptance:
	python3 scripts/acceptance.py

clean:
	rm -f snapstore
	rm -rf .tmp
