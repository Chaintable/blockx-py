PROTO_DIR := blockx/_grpc_client/proto
GEN_DIR := $(PROTO_DIR)/_generated
PROTO_FILES := $(wildcard $(PROTO_DIR)/*.proto)

.PHONY: proto clean-proto

proto:
	@mkdir -p $(GEN_DIR)
	@touch $(GEN_DIR)/__init__.py
	python -m grpc_tools.protoc \
		-I$(PROTO_DIR) \
		--python_out=$(GEN_DIR) \
		--grpc_python_out=$(GEN_DIR) \
		$(PROTO_FILES)

clean-proto:
	rm -rf $(GEN_DIR)
