#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
mkdir -p internal/pb/swagger
protoc -I api --go_out=. --go_opt=module=deadline-service \
  --go-grpc_out=. --go-grpc_opt=module=deadline-service \
  --grpc-gateway_out=. --grpc-gateway_opt=module=deadline-service \
  --openapiv2_out=internal/pb/swagger --openapiv2_opt=json_names_for_fields=false \
  users/users.proto deadlines/deadlines.proto reminders/reminders.proto
python3 scripts/swagger.py
