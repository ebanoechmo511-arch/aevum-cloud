# Build stage
FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY . .
RUN rm -f go.sum && go mod tidy
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o aevum-cloud .

# Runtime stage: ultra-compact alpine (UID 1000 compatible for Hugging Face Spaces)
FROM alpine:3.19
RUN apk --no-cache add ca-certificates

WORKDIR /app
COPY --from=builder /src/aevum-cloud /app/aevum-cloud
RUN chmod -R 777 /app

ENV PORT=8080
EXPOSE 8080

CMD ["/app/aevum-cloud"]
