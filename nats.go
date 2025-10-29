package natsclient

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// Message wraps a NATS message to avoid requiring nats.go import in handlers
type Message struct {
	Subject string
	Data    []byte
	Reply   string
	natsMsg *nats.Msg // Keep reference to original for advanced operations
}

// Respond sends a response to the reply subject (if present)
func (m *Message) Respond(data []byte) error {
	if m.natsMsg == nil {
		return fmt.Errorf("no underlying NATS message")
	}
	return m.natsMsg.Respond(data)
}

// RespondWithError sends an error response
func (m *Message) RespondWithError(errMsg string) error {
	return m.Respond([]byte(fmt.Sprintf(`{"error":"%s"}`, errMsg)))
}

// MessageHandler is a function type for handling incoming messages
type MessageHandler func(msg *Message)

// subscription holds subscription details
type subscription struct {
	sub     *nats.Subscription
	handler MessageHandler
}

// NATS wraps the NATS client with subscription management
type NATS struct {
	conn          *nats.Conn
	server        string
	subscriptions map[string]*subscription
	mu            sync.RWMutex
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
}

// NewNatsClient creates a new NATS client instance
func NewNatsClient(server string) *NATS {
	ctx, cancel := context.WithCancel(context.Background())
	return &NATS{
		server:        server,
		subscriptions: make(map[string]*subscription),
		ctx:           ctx,
		cancel:        cancel,
	}
}

// Connect establishes a connection to the NATS server
func (n *NATS) Connect() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.conn != nil && n.conn.IsConnected() {
		return fmt.Errorf("already connected")
	}

	opts := []nats.Option{
		nats.ReconnectWait(2 * time.Second),
		nats.MaxReconnects(-1), // Unlimited reconnects
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			if err != nil {
				fmt.Printf("NATS disconnected: %v\n", err)
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			fmt.Printf("NATS reconnected to %s\n", nc.ConnectedUrl())
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			fmt.Println("NATS connection closed")
		}),
	}

	conn, err := nats.Connect(n.server, opts...)
	if err != nil {
		return fmt.Errorf("failed to connect to NATS: %w", err)
	}

	n.conn = conn
	return nil
}

// Disconnect closes the connection and all subscriptions
func (n *NATS) Disconnect() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.conn == nil {
		return fmt.Errorf("not connected")
	}

	// Cancel context to stop all goroutines
	n.cancel()

	// Unsubscribe from all channels
	for channelName := range n.subscriptions {
		if err := n.unsubscribe(channelName); err != nil {
			fmt.Printf("Error unsubscribing from %s: %v\n", channelName, err)
		}
	}

	// Wait for all goroutines to finish
	n.wg.Wait()

	// Drain and close connection
	if err := n.conn.Drain(); err != nil {
		n.conn.Close()
		return fmt.Errorf("error draining connection: %w", err)
	}

	n.conn = nil
	return nil
}

// Subscribe subscribes to a channel with a message handler
func (n *NATS) Subscribe(channelName string, handler MessageHandler) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.conn == nil || !n.conn.IsConnected() {
		return fmt.Errorf("not connected to NATS")
	}

	if _, exists := n.subscriptions[channelName]; exists {
		return fmt.Errorf("already subscribed to channel: %s", channelName)
	}

	// Create subscription with handler
	sub, err := n.conn.Subscribe(channelName, func(natsMsg *nats.Msg) {
		n.wg.Go(func() {
		// Wrap the NATS message
		wrappedMsg := &Message{
			Subject: natsMsg.Subject,
			Data:    natsMsg.Data,
			Reply:   natsMsg.Reply,
			natsMsg: natsMsg,
		}			
		handler(wrappedMsg)
		})
	})

	if err != nil {
		return fmt.Errorf("failed to subscribe to %s: %w", channelName, err)
	}

	n.subscriptions[channelName] = &subscription{
		sub:     sub,
		handler: handler,
	}

	return nil
}

// Unsubscribe unsubscribes from a specific channel
func (n *NATS) Unsubscribe(channelName string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.unsubscribe(channelName)
}

// unsubscribe is the internal unsubscribe without locking (must be called with lock held)
func (n *NATS) unsubscribe(channelName string) error {
	sub, exists := n.subscriptions[channelName]
	if !exists {
		return fmt.Errorf("not subscribed to channel: %s", channelName)
	}

	if err := sub.sub.Unsubscribe(); err != nil {
		return fmt.Errorf("failed to unsubscribe from %s: %w", channelName, err)
	}

	delete(n.subscriptions, channelName)
	return nil
}

// UnsubscribeAll unsubscribes from all channels
func (n *NATS) UnsubscribeAll() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	var errs []error
	for channelName := range n.subscriptions {
		if err := n.unsubscribe(channelName); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors unsubscribing: %v", errs)
	}

	return nil
}

// IsConnected returns the connection status
func (n *NATS) IsConnected() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return n.conn != nil && n.conn.IsConnected()
}

// Publish publishes a message to a channel
func (n *NATS) Publish(channelName string, data []byte) error {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if n.conn == nil || !n.conn.IsConnected() {
		return fmt.Errorf("not connected to NATS")
	}

	return n.conn.Publish(channelName, data)
}

// PublishWithReply publishes a message with a reply subject
func (n *NATS) PublishWithReply(channelName, reply string, data []byte) error {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if n.conn == nil || !n.conn.IsConnected() {
		return fmt.Errorf("not connected to NATS")
	}

	return n.conn.PublishRequest(channelName, reply, data)
}

// Request sends a request and waits for a response
func (n *NATS) Request(channelName string, data []byte, timeout time.Duration) (*Message, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if n.conn == nil || !n.conn.IsConnected() {
		return nil, fmt.Errorf("not connected to NATS")
	}

	natsMsg, err := n.conn.Request(channelName, data, timeout)
	if err != nil {
		return nil, err
	}

	// Wrap the response message
	return &Message{
		Subject: natsMsg.Subject,
		Data:    natsMsg.Data,
		Reply:   natsMsg.Reply,
		natsMsg: natsMsg,
	}, nil
}




// GetSubscriptionCount returns the number of active subscriptions
func (n *NATS) GetSubscriptionCount() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.subscriptions)
}

// Shutdown gracefully shuts down the NATS client (for graceful shutdown pattern)
func (n *NATS) Shutdown() error {
	return n.Disconnect()
}
