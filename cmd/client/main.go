package main

import (
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril client...")

	connURL := "amqp://guest:guest@localhost:5672/"
	conn, err := amqp.Dial(connURL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	fmt.Println("Connection successful.")

	// Open publishing channel.
	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Fatal(err)
	}

	gs := gamelogic.NewGameState(username)

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilDirect,
		fmt.Sprintf("%s.%s", routing.PauseKey, username),
		routing.PauseKey,
		pubsub.Transient,
		handlerPause(gs))
	if err != nil {
		log.Fatal(err)
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, username),
		routing.ArmyMovesPrefix+".*",
		pubsub.Transient,
		handlerMove(gs, ch))
	if err != nil {
		log.Fatal(err)
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		"war", // ALl clients will share this queue since the queue name is not unique per client, unlike other queues we created with unique names (using the username).
		routing.WarRecognitionsPrefix+".*",
		pubsub.Durable,
		handlerWar(gs, ch),
	)
	if err != nil {
		log.Fatal(err)
	}

	for {
		input := gamelogic.GetInput()
		if len(input) == 0 {
			continue
		}
		switch input[0] {
		case "spawn":
			err := gs.CommandSpawn(input)
			if err != nil {
				fmt.Printf("%v\n", err)
				continue
			}
		case "move":
			mv, err := gs.CommandMove(input)
			if err != nil {
				fmt.Printf("%v\n", err)
				continue
			}
			err = pubsub.PublishJSON(ch, routing.ExchangePerilTopic, fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, username), mv)
			if err != nil {
				fmt.Printf("%v\n", err)
				continue
			}
			fmt.Println("Move published.")
		case "status":
			gs.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			if len(input) != 2 {
				continue
			}
			n, err := strconv.Atoi(input[1])
			if err != nil {
				fmt.Println("Invalid number. Try 'help' for spam instructions.")
				continue
			}
			for i := 0; i < n; i++ {
				logMsg := routing.GameLog{
					CurrentTime: time.Now(),
					Message:     gamelogic.GetMaliciousLog(),
					Username:    username,
				}
				err := pubsub.PublishGameLog(ch, logMsg)
				if err != nil {
					fmt.Printf("%v\n", err)
					break
				}
			}
		case "quit":
			gamelogic.PrintQuit()
			return
		default:
			fmt.Println("Do not understand command.")
		}
	}
}
