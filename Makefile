BIN_DIR := bin

.PHONY: build test clean install

build:
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/kakaomcp ./cmd/kakaomcp
	go build -o $(BIN_DIR)/kakaosync ./cmd/kakaosync

test:
	go test -race -v ./...

install: build
	mkdir -p $(HOME)/.local/bin
	install -m 0755 $(BIN_DIR)/kakaomcp $(HOME)/.local/bin/kakaomcp
	install -m 0755 $(BIN_DIR)/kakaosync $(HOME)/.local/bin/kakaosync

clean:
	rm -rf $(BIN_DIR)
