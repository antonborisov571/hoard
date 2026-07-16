FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/hoardd ./cmd/hoardd \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/hoardctl ./cmd/hoardctl

FROM alpine:3.21
RUN adduser -D -H hoard
COPY --from=build /out/hoardd /usr/local/bin/hoardd
COPY --from=build /out/hoardctl /usr/local/bin/hoardctl
USER hoard
EXPOSE 4700 9700
ENTRYPOINT ["hoardd"]
CMD ["-config", "/etc/hoard/hoard.yaml"]
