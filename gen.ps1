$ErrorActionPreference = "Stop"
protoc `
  --go_out=. --go_opt=module=github.com/huskischlender/hoard `
  --go-grpc_out=. --go-grpc_opt=module=github.com/huskischlender/hoard `
  api/hoard.proto
