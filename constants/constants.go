package constants

const (
	RabbitMQURL = "amqp://guest:guest@localhost:5672/"

	// Exchanges
	ExchangeMarket    = "market"
	ExchangeOrders    = "orders"
	ExchangeFills     = "fills"
	ExchangePositions = "positions"

	// Routing Keys
	RoutingKeyOrderIntent    = "order.intent."
	RoutingKeyOrderCreated   = "order.created."
	RoutingKeyOrderSubmitted = "order.submitted."
	RoutingKeyOrderFilled    = "order.filled"
	RoutingKeyPositionUpdate = "position.updated."

	// Queues
	QueueStrategyMarketData = "strategy.market-data"
	QueueRiskIntents        = "risk.intents"
	QueueRiskOrderLifecycle = "risk.orders"
	QueueExecutionOrders    = "execution.orders"
	QueuePositionFills      = "position.fills"

	DBPathPosition = "data/position.db"
	DBPathRisk      = "data/risk.db"
)
