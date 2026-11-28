#!/bin/sh
# Regenerates the Go and Python code for proto/nucladb.proto.
# Needs protoc, protoc-gen-go, protoc-gen-go-grpc, and a Python with
# grpcio-tools==1.84.0, matching the grpcio>=1.84 floor in pyproject.toml
# (set PYTHON to pick one).
set -eu
cd "$(dirname "$0")/.."
mod=github.com/Rakshit-gen/nucladb
protoc -I . --go_out=. --go_opt=module=$mod --go-grpc_out=. --go-grpc_opt=module=$mod proto/nucladb.proto
cd clients/python
"${PYTHON:-python3}" -m grpc_tools.protoc -I ../../proto \
  --python_out=nucladb --grpc_python_out=nucladb --pyi_out=nucladb \
  ../../proto/nucladb.proto
# The generator writes an absolute import; the package needs a relative one.
sed -i.bak 's/^import nucladb_pb2 as/from . import nucladb_pb2 as/' nucladb/nucladb_pb2_grpc.py
rm -f nucladb/nucladb_pb2_grpc.py.bak
