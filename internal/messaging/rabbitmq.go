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

// ChannelWithConfirm creates a channel and turns on Publisher Confirms
func (r *RabbitMQ) ChannelWithConfirm() (*amqp.Channel, error) {
	ch, err := r.conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open channel: %w", err)
	}

	// Put channel into confirm mode
	if err := ch.Confirm(false); err != nil {
		ch.Close()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}

	return ch, nil
}

// PublishPersistent writes to disk AND waits for broker ACK
func (r *RabbitMQ) PublishPersistent(
	ch *amqp.Channel,
	exchange string,
	routingKey string,
	body []byte,
) error {
	// Publish with confirmation
	deferredConfirm, err := ch.PublishWithDeferredConfirm(
		exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("failed to publish: %w", err)
	}

	// Wait for RabbitMQ to acknowledge the message
	confirmed, err := deferredConfirm.WaitContext(ch.Context())
	if err != nil {
		return fmt.Errorf("waiting for confirm: %w", err)
	}
	if !confirmed {
		return fmt.Errorf("message was nacked by broker")
	}

	return nil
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
