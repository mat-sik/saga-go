.PHONY: test
test:
	go test ./...

VERSION ?= $(shell git tag -l 'saga/v*' | sed 's|saga/v||' | sort -V | tail -1)

.PHONY: docker-build-mail-sender docker-build-tx-consumer docker-build-tx-producer docker-build-tx-validator docker-build

docker-build-mail-sender:
	docker build -f cmd/mail-sender/Dockerfile -t mail-sender:$(VERSION) .

docker-build-tx-consumer:
	docker build -f cmd/tx-consumer/Dockerfile -t tx-consumer:$(VERSION) .

docker-build-tx-producer:
	docker build -f cmd/tx-producer/Dockerfile -t tx-producer:$(VERSION) .

docker-build-tx-validator:
	docker build -f cmd/tx-validator/Dockerfile -t tx-validator:$(VERSION) .

docker-build: docker-build-mail-sender docker-build-tx-consumer docker-build-tx-producer docker-build-tx-validator

IMAGES := mail-sender tx-consumer tx-producer tx-validator
IMAGE_FILES := deploy/docker-compose.yaml $(foreach i,$(IMAGES),deploy/k8s/manifests/saga-go/$(i)/$(i).yaml)
MINIKUBE_PROFILE ?= saga-go

.PHONY: minikube-load set-image-version

minikube-load:
	@for i in $(IMAGES); do \
		echo "Loading $$i:$(VERSION)"; \
		minikube image load -p $(MINIKUBE_PROFILE) $$i:$(VERSION) || exit 1; \
	done

set-image-version:
	@for f in $(IMAGE_FILES); do \
		sed -i.bak -E 's/(image: (mail-sender|tx-consumer|tx-producer|tx-validator)):.*/\1:$(VERSION)/' $$f && rm $$f.bak || exit 1; \
	done
	@echo "Image version set to $(VERSION)"
