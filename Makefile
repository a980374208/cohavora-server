.PHONY: build test vet proto cleanroom-check

PROTOC ?= protoc
BINARY ?= out/cohavora-server

build:
	go build -trimpath -o $(BINARY) ./cmd/cohavora-server

test:
	go test -count=1 ./...

vet:
	go vet ./...

proto:
	$(PROTOC) -I proto/wire --go_out=internal/wire/meetingnotify --go_opt=paths=source_relative proto/wire/meeting_notify.proto

cleanroom-check:
	python scripts/check_cleanroom.py
