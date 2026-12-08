package pubsub

import (
	"encoding/json"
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

type AckType string

const (
	Ack         AckType = "ack"
	NackRequeue AckType = "nack_requeue"
	NackDiscard AckType = "nack_discard"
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
	ch, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("create channel on connection: %w", err)
	}
	queue, err := ch.QueueDeclare(
		queueName,
		queueType == Durable,
		queueType == Transient,
		queueType == Transient,
		false,
		amqp.Table{
			"x-dead-letter-exchange": "peril_dlx",
		},
	)
	if err != nil {
		ch.Close() // We already return a more important error in this path, hence ignore channel close error.
		return nil, amqp.Queue{}, fmt.Errorf("declare queue: %w", err)
	}
	err = ch.QueueBind(queue.Name, key, exchange, false, nil)
	if err != nil {
		ch.Close()
		return nil, amqp.Queue{}, fmt.Errorf("bind exchange to queue: %w", err)
	}
	return ch, queue, nil
}

// SubscribeJSON declares and binds the queue, then consumes messages in a
// background goroutine. Each message body is decoded as JSON into T and passed
// to handler. Messages that fail to decode are nacked without requeue.
// It returns once the consumer is started.
func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
) error {
	// Ensure given queue exists and is bound to the exchange.
	ch, queue, err := DeclareAndBind(
		conn,
		exchange,
		queueName,
		key,
		queueType,
	)
	if err != nil {
		return fmt.Errorf("declare and bind queue: %w", err)
	}
	// Pass "" for consumer name so it is automatically generated.
	messages, err := ch.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		ch.Close()
		return fmt.Errorf("consume messages: %w", err)
	}
	go func() {
		for msg := range messages {
			var data T
			err := json.Unmarshal(msg.Body, &data)
			if err != nil {
				fmt.Printf("decode message: %v\n", err)
				_ = msg.Nack(false, false) // We don't requeue the message because if it can't be decoded we'll run into an infinite redelivery loop.
				continue
			}
			ackTyp := handler(data)
			switch ackTyp {
			case Ack:
				err = msg.Ack(false)
				if err != nil {
					fmt.Printf("acknowledge message: %v\n", err)
					continue
				}
				fmt.Println("ack occurred.")
			case NackRequeue:
				err = msg.Nack(false, true)
				if err != nil {
					fmt.Printf("negative acknowledge message and requeue: %v\n", err)
					continue
				}
				fmt.Println("nack requeue occurred.")
			case NackDiscard:
				discard(msg, "nack discard occurred.")
			default:
				discard(msg, "unknown ack type, discarding.")
			}
		}
	}()
	return nil
}

// discard nacks msg without requeue and logs logMsg on success.
func discard(msg amqp.Delivery, logMsg string) {
	err := msg.Nack(false, false)
	if err != nil {
		fmt.Printf("nack discard: %v\n", err)
	} else {
		fmt.Println(logMsg)
	}
}
