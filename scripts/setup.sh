#!/bin/bash
# Run once after installing RabbitMQ

rabbitmqadmin declare exchange name=market type=topic durable=true
rabbitmqadmin declare exchange name=signals type=topic durable=true
rabbitmqadmin declare exchange name=orders type=topic durable=true
rabbitmqadmin declare exchange name=fills type=topic durable=true

rabbitmqadmin declare queue name=strategy.market-data durable=true
rabbitmqadmin declare queue name=risk.signals durable=true
rabbitmqadmin declare queue name=execution.orders durable=true
rabbitmqadmin declare queue name=position.fills durable=true

rabbitmqadmin declare binding source=market destination=strategy.market-data routing_key="tick.*"
rabbitmqadmin declare binding source=signals destination=risk.signals routing_key="signal.*"
rabbitmqadmin declare binding source=orders destination=execution.orders routing_key="order.*"
rabbitmqadmin declare binding source=fills destination=position.fills routing_key="order.filled"

echo "Topology ready."
