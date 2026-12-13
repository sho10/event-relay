FROM golang:1.23-alpine AS build
WORKDIR /app
COPY . .
RUN go mod tidy && CGO_ENABLED=0 go build -o /worker .
FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /worker /worker
CMD ["/worker"]
