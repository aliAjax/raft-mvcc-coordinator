FROM golang:1.22-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /out/coordinator ./cmd/server
FROM alpine:3.20
WORKDIR /app
COPY --from=build /out/coordinator /coordinator
COPY configs ./configs
USER 65532:65532
ENTRYPOINT ["/coordinator"]
