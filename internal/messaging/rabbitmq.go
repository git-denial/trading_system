package messaging

import (
	"fmt"
	"trading-system/constants"
	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQ struct {
	conn *amqp.Connection
}

func NewRabbitMQ() (*RabbitMQ, error) {
	url := constants.RabbitMQURL
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("connect to RabbitMQ: %w", err)
	}

	return &RabbitMQ{
		conn: conn,
	}, nil
}

func (r *RabbitMQ) Close() error {
	return r.conn.Close()
}

func (r *RabbitMQ) Channel() (*amqp.Channel, error) {
	ch, err := r.conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open RabbitMQ channel: %w", err)
	}

	return ch, nil
}

func (r *RabbitMQ) DeclareExchange(
	ch *amqp.Channel,
	name string,
) error {
	return ch.ExchangeDeclare(
		name,
		"topic",
		true,
		false,
		false,
		false,
		nil,
	)
}

func (r *RabbitMQ) Publish(
	ch *amqp.Channel,
	exchange string,
	routingKey string,
	body []byte,
) error {
	return ch.Publish(
		exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			Body:        body,
		},
	)
}

// PublishPersistent writes the message to disk so it survives broker restarts.
// Ideal for: Orders, Fills, Account balance updates.
func (r *RabbitMQ) PublishPersistent(
	ch *amqp.Channel,
	exchange string,
	routingKey string,
	body []byte,
) error {
	return ch.Publish(
		exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent, // Mode 2: Durable to disk
			ContentType:  "application/json",
			Body:         body,
		},
	)
}

func (r *RabbitMQ) DeclareQueue(
	ch *amqp.Channel,
	name string,
) (amqp.Queue, error) {
	return ch.QueueDeclare(
		name,
		true,  // durable
		false, // auto-delete
		false, // exclusive
		false, // no-wait
		nil,
	)
}

func (r *RabbitMQ) BindQueue(
	ch *amqp.Channel,
	queue string,
	exchange string,
	routingKey string,
) error {
	return ch.QueueBind(
		queue,
		routingKey,
		exchange,
		false,
		nil,
	)
}

func (r *RabbitMQ) Consume(
	ch *amqp.Channel,
	queue string,
) (<-chan amqp.Delivery, error) {
	return ch.Consume(
		queue,
		"",
		false, // auto-ack
		false, // exclusive
		false, // no-local
		false, // no-wait
		nil,
	)
}

func (r *RabbitMQ) ConsumeWithQoS(
	ch *amqp.Channel,
	queue string,
	prefetchCount int,
) (<-chan amqp.Delivery, error) {
	// Set prefetch limit
	err := ch.Qos(
		prefetchCount, // how many unacked messages to receive at once
		0,             // prefetch size (0 = unlimited bytes)
		false,         // applies to this channel only
	)
	if err != nil {
		return nil, fmt.Errorf("set QoS on channel: %w", err)
	}

	return ch.Consume(
		queue,
		"",
		false, // manual ACK
		false, // exclusive
		false, // no-local
		false, // no-wait
		nil,
	)
}
