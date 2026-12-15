package pubsub

import (
	"bytes"
	"encoding/gob"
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
// It returns nil once the consumer has started, or an error if setup fails.
func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
) error {
	return subscribe(
		conn,
		exchange,
		queueName,
		key,
		queueType,
		handler,
		func(data []byte) (T, error) {
			var result T
			err := json.Unmarshal(data, &result)
			return result, err
		},
	)
}

// SubscribeGob declares and binds the queue, then consumes messages in a
// background goroutine. Each message body is decoded as gob into T and passed
// to handler. Messages that fail to decode are nacked without requeue.
// It returns nil once the consumer has started, or an error if setup fails.
func SubscribeGob[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
) error {
	return subscribe(
		conn,
		exchange,
		queueName,
		key,
		queueType,
		handler,
		func(data []byte) (T, error) {
			var result T
			dec := gob.NewDecoder(bytes.NewBuffer(data))
			err := dec.Decode(&result)
			return result, err
		},
	)
}

// subscribe declares and binds the queue, starts consuming messages, and
// processes them in a background goroutine. Each message body is decoded using
// unmarshaller and passed to handler, which determines whether the message is
// acked, nacked and requeued, or discarded. Messages that fail to decode are
// nacked without requeue. It returns nil once the consumer has started, or an
// error if queue setup or consuming fails.
func subscribe[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
	unmarshaller func([]byte) (T, error),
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

	// Ensure each client only prefetches 10 messages at a time to allow other clients to get messages while one client is processing.
	// Place this before consume so the limit applies on consumption.
	err = ch.Qos(10, 0, false)
	if err != nil {
		ch.Close()
		return fmt.Errorf("limit prefetch count: %w", err)
	}

	// Pass "" for consumer name so it is automatically generated.
	messages, err := ch.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		ch.Close()
		return fmt.Errorf("consume messages: %w", err)
	}
	go func() {
		defer ch.Close()
		for msg := range messages {
			data, err := unmarshaller(msg.Body)
			if err != nil {
				fmt.Printf("decode message: %v\n", err)
				_ = msg.Nack(false, false)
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
