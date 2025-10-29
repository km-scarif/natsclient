# NATS Client Wrapper

A thread-safe Go wrapper for the NATS messaging system with built-in graceful shutdown support.

## go.mod

```go
module github.com/km-scarif/natsclient

go 1.25

require github.com/nats-io/nats.go v1.31.0
```

## Features

- Thread-safe subscription management
- Multiple concurrent subscriptions
- Background message processing with goroutines
- Graceful shutdown support
- Automatic reconnection handling
- Request-reply pattern support
- Simple API

## Usage

### Basic Setup

```go
import natsclient "github.com/km-scarif/natsclient"

// Create global instance
var natsClient *natsclient.NATS

func main() {
    // Initialize
    natsClient = natsclient.NewNatsClient("nats://localhost:4222")
    
    // Connect
    if err := natsClient.Connect(); err != nil {
        panic(err)
    }
    
    // Subscribe to channels
    natsClient.Subscribe("events.user", handleUserEvents)
    natsClient.Subscribe("events.order", handleOrderEvents)
}

func handleUserEvents(msg *nats.Msg) {
    fmt.Printf("Received: %s\n", string(msg.Data))
    // Your processing logic
}
```

### Publishing Messages

```go
// Simple publish
err := natsClient.Publish("events.user", []byte(`{"action":"created"}`))

// Request-reply
msg, err := natsClient.Request("service.get", []byte(`{"id":123}`), 2*time.Second)
```

### Graceful Shutdown

```go
func gracefulShutdown(nats *natsclient.NATS, done chan bool) {
    ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
    defer stop()
    
    <-ctx.Done()
    
    if nats != nil && nats.IsConnected() {
        nats.Shutdown()
    }
    
    done <- true
}
```

## API Reference

### NewNatsClient(server string) *NATS
Creates a new NATS client instance.

### Connect() error
Establishes connection to NATS server with auto-reconnect.

### Disconnect() error
Gracefully closes all subscriptions and connection.

### Subscribe(channelName string, handler MessageHandler) error
Subscribes to a channel with a message handler. Handlers run in background goroutines.

### Unsubscribe(channelName string) error
Unsubscribes from a specific channel.

### UnsubscribeAll() error
Unsubscribes from all channels.

### IsConnected() bool
Returns connection status.

### Publish(channelName string, data []byte) error
Publishes a message to a channel.

### Request(channelName string, data []byte, timeout time.Duration) (*nats.Msg, error)
Sends a request and waits for a response.

### Shutdown() error
Alias for Disconnect() - for graceful shutdown pattern compatibility.

## Project Structure

```
your-module/
├── natsclient/
│   └── nats.go          # Main wrapper implementation
├── main.go              # Example usage
├── go.mod
└── README.md
```

## Notes

- All message handlers run in separate goroutines
- The wrapper handles goroutine synchronization during shutdown
- Subscriptions are tracked and automatically cleaned up on disconnect
- Connection automatically reconnects on failures
- Thread-safe for concurrent operations



