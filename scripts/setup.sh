#!/bin/bash
# Run once after installing RabbitMQ

# 1. Declare Exchanges (signals removed, positions added)
rabbitmqadmin declare exchange name=market type=topic durable=true
rabbitmqadmin declare exchange name=orders type=topic durable=true
rabbitmqadmin declare exchange name=fills type=topic durable=true
rabbitmqadmin declare exchange name=positions type=topic durable=true

# 2. Declare Queues (hyphenated names, added risk-positions)
rabbitmqadmin declare queue name=strategy.market-data durable=true
rabbitmqadmin declare queue name=risk.intents durable=true
rabbitmqadmin declare queue name=execution.orders durable=true
rabbitmqadmin declare queue name=position.fills durable=true
rabbitmqadmin declare queue name=risk.positions durable=true

# 3. Declare Bindings
rabbitmqadmin declare binding source=market destination=strategy-market-data routing_key="tick.#"
rabbitmqadmin declare binding source=orders destination=risk.intents routing_key="order.intent.#"
rabbitmqadmin declare binding source=orders destination=execution.orders routing_key="order.created.#"
rabbitmqadmin declare binding source=fills destination=position.fills routing_key="order.filled"
rabbitmqadmin declare binding source=positions destination=risk.positions routing_key="position.#"

rabbitmqadmin declare queue name=risk.orders durable=true
rabbitmqadmin declare binding source=orders destination=risk.orders routing_key="order.submitted.#"
rabbitmqadmin declare binding source=fills destination=risk.orders routing_key="order.filled"

echo "Topology ready."
