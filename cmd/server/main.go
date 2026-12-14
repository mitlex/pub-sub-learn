package main

import (
	"fmt"
	"log"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril server...")

	connURL := "amqp://guest:guest@localhost:5672/" // Tells our app where to connect to the RabbitMQ server.
	conn, err := amqp.Dial(connURL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close() // Ensures connection closes on program exit.
	fmt.Println("Connection successful.")

	// Open publishing channel.
	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()

	err = pubsub.SubscribeGob(
		conn,
		routing.ExchangePerilTopic,
		routing.GameLogSlug,
		routing.GameLogSlug+".*",
		pubsub.Durable,
		handlerGameLog(),
	)
	if err != nil {
		log.Fatal(err)
	}

	gamelogic.PrintServerHelp()
	for {
		input := gamelogic.GetInput()
		if len(input) == 0 { // Avoids panic if input is empty.
			continue
		}
		switch input[0] {
		case "pause":
			fmt.Println("Sending a pause message...")
			// Tell every listening player that the game is paused. The message goes
			// to the direct exchange with the pause routing key, and the exchange
			// forwards it to any queues bound to that key.
			err = pubsub.PublishJSON(ch, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: true})
			if err != nil {
				log.Fatal(err)
			}
		case "resume":
			fmt.Println("Sending a resume message...")
			err = pubsub.PublishJSON(ch, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: false})
			if err != nil {
				log.Fatal(err)
			}
		case "quit":
			fmt.Println("Exiting Peril...")
			return
		default:
			fmt.Println("Do not understand command.")
		}
	}
}
