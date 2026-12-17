BINARY := cantus-loadstream

.PHONY: test build clean

test:
	go test ./...
	go vet ./...

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(BINARY) .

clean:
	rm -f $(BINARY)
