package pubsub

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

// SimpleQueueType represents whether a queue is Durable or Transient.
type SimpleQueueType string

const (
	// Durable and Transient are the supported queue lifetimes.
	Durable   SimpleQueueType = "durable"
	Transient SimpleQueueType = "transient"
)

// DeclareAndBind opens a new channel on conn, declares a queue named
// queueName, and binds it to exchange with the routing key.
//
// A Durable queue survives broker restarts and is neither exclusive nor
// auto-deleted. A Transient queue is exclusive to this connection and is
// deleted automatically when its last consumer disconnects.
//
// On success it returns the open channel and the declared queue. The caller
// owns the channel and is responsible for closing it. On error it returns a
// nil channel, and any channel opened along the way has already been closed.
func DeclareAndBind(
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
) (*amqp.Channel, amqp.Queue, error) {
	chann, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("create channel on connection: %w", err)
	}
	queue, err := chann.QueueDeclare(
		queueName,
		queueType == Durable,
		queueType == Transient,
		queueType == Transient,
		false,
		nil,
	)
	if err != nil {
		chann.Close() // We already return a more important error in this path, hence ignore channel close error.
		return nil, amqp.Queue{}, fmt.Errorf("declare queue: %w", err)
	}
	err = chann.QueueBind(queue.Name, key, exchange, false, nil)
	if err != nil {
		chann.Close()
		return nil, amqp.Queue{}, fmt.Errorf("bind exchange to queue: %w", err)
	}
	return chann, queue, nil
}
