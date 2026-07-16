$ErrorActionPreference = "Stop"
protoc `
  --go_out=. --go_opt=module=github.com/antonborisov571/hoard `
  --go-grpc_out=. --go-grpc_opt=module=github.com/antonborisov571/hoard `
  api/hoard.proto
