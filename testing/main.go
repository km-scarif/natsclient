package main

import (
	"context"
	"fmt"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	// "github.com/nats-io/nats.go"
	natsclient "github.com/km-scarif/natsclient" // Replace with your actual module path
)

var (
	// Global NATS client instance
	natsClient *natsclient.NATS
)

func main() {
	// Initialize NATS client
	natsClient = natsclient.NewNatsClient("nats://nats.server.com")
	
	// Connect to NATS
	if err := natsClient.Connect(); err != nil {
		panic(fmt.Sprintf("Failed to connect to NATS: %v", err))
	}
	fmt.Println("Connected to NATS")

	// Subscribe to multiple channels
	if err := natsClient.Subscribe("events.user", handleUserEvents); err != nil {
		panic(fmt.Sprintf("Failed to subscribe to user events: %v", err))
	}

	if err := natsClient.Subscribe("events.order", handleOrderEvents); err != nil {
		panic(fmt.Sprintf("Failed to subscribe to order events: %v", err))
	}

	if err := natsClient.Subscribe("notifications.*", handleNotifications); err != nil {
		panic(fmt.Sprintf("Failed to subscribe to notifications: %v", err))
	}

	fmt.Printf("Subscribed to %d channels\n", natsClient.GetSubscriptionCount())

	// Create a done channel to signal when the shutdown is complete
	done := make(chan bool, 1)

	// Start your other services (workers, schedulers, etc.)
	// workerAgent := service.NewWorkerAgent(cfg)
	// scheduleAgent := service.NewScheduleAgent(cfg)
	
	// Start HTTP server
	echoServer := &http.Server{
		Addr:    ":8080",
		Handler: http.DefaultServeMux,
	}

	// Run graceful shutdown in a separate goroutine
	go gracefulShutdown(echoServer, natsClient, done)

	// Start the HTTP server in a goroutine
	go func() {
		fmt.Println("Starting HTTP server on :8080")
		err := echoServer.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			panic(fmt.Sprintf("http server error: %s", err))
		}
	}()

    // run a publish example...
    fmt.Println("run a publish example to events.user...")
    publishExample()



	// Wait for the graceful shutdown to complete
	<-done
	fmt.Println("Graceful shutdown complete...")
}

// Message handlers for different channels
func handleUserEvents(msg *natsclient.Message) {
	fmt.Printf("Received user event on %s: %s\n", msg.Subject, string(msg.Data))
	
	// Process the message
	// Your business logic here
	
	// Example: Acknowledge the message if needed
	if msg.Reply != "" {
		msg.Respond([]byte("processed"))
	}
}

func handleOrderEvents(msg *natsclient.Message) {
	fmt.Printf("Received order event on %s: %s\n", msg.Subject, string(msg.Data))
	
	// Process the message
	// Your business logic here
}

func handleNotifications(msg *natsclient.Message) {
	fmt.Printf("Received notification on %s: %s\n", msg.Subject, string(msg.Data))
	
	// Process the message
	// Your business logic here
}

// gracefulShutdown handles cleanup of all services
func gracefulShutdown(
	apiServer *http.Server,
	nats *natsclient.NATS,
	done chan bool,
) {
	// Create context that listens for the interrupt signal from the OS
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Listen for the interrupt signal
	<-ctx.Done()
	fmt.Println("Shutting down gracefully, press Ctrl+C again to force")

	// The context is used to inform services they have 5 seconds to finish
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Shutdown NATS client
	if nats != nil && nats.IsConnected() {
		fmt.Println("Shutting down NATS client...")
		func() {
			defer func() {
				if r := recover(); r != nil {
					fmt.Println("NATS client was already shut down...")
				}
			}()
			if err := nats.Shutdown(); err != nil {
				fmt.Printf("Error shutting down NATS: %v\n", err)
			}
		}()
		fmt.Println("NATS client shutdown...")
	} else {
		fmt.Println("NATS client is nil or not connected... skipping shutdown...")
	}

	// Shutdown other services (workers, schedulers, etc.)
	// Add your other service shutdowns here

	// Shutdown HTTP server
	if err := apiServer.Shutdown(ctx); err != nil {
		fmt.Printf("API Server forced to shutdown with error: %v\n", err)
	}
	fmt.Println("API Server shutdown...")

	// Notify the main goroutine that the shutdown is complete
	done <- true
}

// Example: Publishing messages from your application
func publishExample() {

    time.Sleep(15*time.Second)


	// Simple publish
	err := natsClient.Publish("events.user", []byte(`{"action":"user.created","id":123}`))
	if err != nil {
		fmt.Printf("Error publishing: %v\n", err)
	}

	// // Request-reply pattern
	// msg, err := natsClient.Request("service.user.get", []byte(`{"id":123}`), 2*time.Second)
	// if err != nil {
	// 	fmt.Printf("Error in request: %v\n", err)
	// } else {
	// 	fmt.Printf("Response: %s\n", string(msg.Data))
	// }
}
