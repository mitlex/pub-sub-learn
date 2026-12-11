package main

import (
	"fmt"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

// handlerPause returns a handler that applies pause/resume state changes
// to the game state and always acks the message.
func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
	return func(ps routing.PlayingState) pubsub.AckType {
		defer fmt.Print("> ") // Defer this print so we display a new prompt once func(routing.PlayingState) returns.
		gs.HandlePause(ps)
		return pubsub.Ack
	}
}

// handlerMove returns a message handler function that processes incoming army moves.
// It evaluates the move against the current game state and, if the move results in war,
// publishes a war recognition event. It returns Ack if the move was safe or if the
// war recognition was published successfully, NackRequeue if publishing failed,
// and NackDiscard for unhandled outcomes.
func handlerMove(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.ArmyMove) pubsub.AckType {
	return func(mv gamelogic.ArmyMove) pubsub.AckType {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(mv)
		switch outcome {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			data := gamelogic.RecognitionOfWar{
				Attacker: mv.Player,
				Defender: gs.GetPlayerSnap(),
			}
			err := pubsub.PublishJSON(ch, routing.ExchangePerilTopic, fmt.Sprintf("%s.%s", routing.WarRecognitionsPrefix, gs.Player.Username), data)
			if err != nil {
				fmt.Printf("publish recognition of war: %v\n", err)
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		default:
			return pubsub.NackDiscard
		}
	}
}

// handlerWar returns a handler that resolves a RecognitionOfWar message.
// Messages for a war the client isn't involved in are requeued so another
// client can handle them. Wars with no units and unknown outcomes are
// discarded. Resolved wars (won, lost, or drawn) are acked.
func handlerWar(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.RecognitionOfWar) pubsub.AckType {
	return func(rw gamelogic.RecognitionOfWar) pubsub.AckType {
		defer fmt.Print("> ")
		outcome, winner, loser := gs.HandleWar(rw)
		logMsg := ""
		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon, gamelogic.WarOutcomeYouWon:
			logMsg = fmt.Sprintf("%s won a war against %s", winner, loser)
		case gamelogic.WarOutcomeDraw:
			logMsg = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)
		default:
			fmt.Println("error: unrecognized war outcome; discarding.")
			return pubsub.NackDiscard
		}
		gl := routing.GameLog{
			CurrentTime: time.Now(),
			Message:     logMsg,
			Username:    gs.Player.Username,
		}
		err := pubsub.PublishGameLog(ch, gl)
		if err != nil {
			fmt.Printf("publish game log: %v\n", err)
			return pubsub.NackRequeue
		}
		return pubsub.Ack
	}
}
