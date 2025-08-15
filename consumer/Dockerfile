# Start the build stage with a full Go image
FROM golang:1.25.0-alpine3.22 AS builder

# Set the working directory inside the container
WORKDIR /app

# Copy the go.mod and go.sum files to handle dependencies
COPY go.mod go.sum ./

# Copy the source code for the main application
COPY consumer/main.go ./main.go

# Download all dependencies
RUN go mod tidy

# Build the Go application into a statically-linked binary
RUN go build -o /kafka-consumer main.go

# Start the final stage with the minimal alpine base image
FROM alpine:3.22

# Copy the compiled binary from the 'builder' stage
# The path is relative to the builder's WORKDIR
COPY --from=builder /kafka-consumer /kafka-consumer

# Define the command to run the binary
ENTRYPOINT ["/kafka-consumer"]