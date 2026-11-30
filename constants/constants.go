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

        // Dead-lettering. Every OrderCreated risk publishes carries a
        // per-message TTL (OrderCreatedTTLMillis). Whatever
        // execution.orders refuses — TTL expiry (execution down, backlog)
        // or a poison-drop — the broker dead-letters into
        // QueueExecutionDeadLetters, which the risk engine consumes to
        // release those orders' reservations: the only way a reservation
        // leaves the book besides its order's fill.
        ExchangeDeadLetter        = "dead.letters"
        QueueExecutionDeadLetters = "execution.orders.dead"
        OrderCreatedTTLMillis     int64 = 60000

        // SQLite state files. One file per service — never share a file
        // between processes (single-writer ownership is a design rule, not a
        // preference). OpenDB creates the parent directory if needed.
        DBPathPosition = "data/position.db"
        DBPathRisk      = "data/risk.db"

        // Risk engine position limit. Lives here (not as a private var in
        // cmd/risk) so the chaos harness verifies the same number the risk
        // engine enforces.
        MaxPositionQuantity = "0.2"
)
