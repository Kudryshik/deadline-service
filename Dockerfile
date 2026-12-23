FROM golang:1.23-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG SERVICE
RUN CGO_ENABLED=0 go build -o /service ./cmd/${SERVICE}

FROM alpine:3.21
RUN adduser -D service
USER service
COPY --from=builder /service /service
EXPOSE 8080 9090
ENTRYPOINT ["/service"]
