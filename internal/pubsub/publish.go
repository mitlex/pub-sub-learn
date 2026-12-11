package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

// PublishJSON marshals val to JSON and publishes it to the given exchange
// using the given routing key. It returns an error if marshaling or
// publishing fails.
// The message is sent with application/json content type.
func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	data, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("Marshal JSON: %w", err)
	}
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        data,
	})
	if err != nil {
		return fmt.Errorf("Publish with context: %w", err)
	}
	return nil
}

// PublishGob encodes val using encoding/gob and publishes it to the given
// exchange using the given routing key. It returns an error if encoding or
// publishing fails.
// The message is sent with application/gob content type.
func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	var network bytes.Buffer
	enc := gob.NewEncoder(&network)
	err := enc.Encode(val)
	if err != nil {
		return fmt.Errorf("Encode Gob: %w", err)
	}
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/gob",
		Body:        network.Bytes(),
	})
	if err != nil {
		return fmt.Errorf("Publish with context: %w", err)
	}
	return nil
}

// PublishGameLog serializes gl with gob and publishes it to the peril topic
// exchange using the routing key GameLogSlug.username. It returns an error
// if encoding or publishing fails.
func PublishGameLog(ch *amqp.Channel, gl routing.GameLog) error {
	err := PublishGob(ch, routing.ExchangePerilTopic, fmt.Sprintf("%s.%s", routing.GameLogSlug, gl.Username), gl)
	if err != nil {
		return fmt.Errorf("publish game log with gob: %w", err)
	}
	return nil
}
