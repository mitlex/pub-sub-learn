package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril server...")

	connectionURL := "amqp://guest:guest@localhost:5672/" // Tells our app where to connect to the RabbitMQ server.
	connection, err := amqp.Dial(connectionURL)
	if err != nil {
		log.Fatal(err)
	}
	defer connection.Close() // Ensures connection closes on program exit.
	fmt.Println("Connection successful.")

	// Open a channel on the existing connection. The channel is what we use
	// to publish messages and, later, declare queues and exchanges.
	connectionChannel, err := connection.Channel()
	if err != nil {
		log.Fatal(err)
	}

	// Tell every listening player that the game is paused. The message goes
	// to the direct exchange with the pause routing key, and the exchange
	// forwards it to any queues bound to that key.
	err = pubsub.PublishJSON(connectionChannel, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: true})
	if err != nil {
		log.Fatal(err)
	}

	// wait for ctrl+c
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan // Recieve and discard interrupt signal when Notify sends it, unblocking and moving to print message below and finally our defer closes the connection prior to main exit

	fmt.Println("\nPeril is shutting down...")
}
