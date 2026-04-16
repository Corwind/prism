FROM golang:1.23-alpine AS builder
WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o prism ./cmd/prism

FROM alpine:3.20
RUN apk --no-cache add ca-certificates
COPY --from=builder /build/prism /usr/local/bin/prism
EXPOSE 8126 9090
ENTRYPOINT ["prism"]
