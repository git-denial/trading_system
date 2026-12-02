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

        // Drain-gate timing. The dead-letter worker proves risk.orders
        // quiescent by round-tripping a lifecycle.barrier message through
        // the lifecycle queue (see cmd/risk): the barrier is bounded by
        // the backlog ahead of it, never by ongoing traffic, but a
        // barrier that cannot round-trip at all (lifecycle worker gone
        // or wedged) must never wedge the dead-letter worker with it —
        // LifecycleBarrierTimeoutMillis is that backstop. A SUBMITTED
        // reservation whose dead-letter fired is released only after
        // SubmittedReleaseGraceMillis, belt and braces behind the barrier;
        // the deferred-release worker scans every
        // DeferredReleaseScanMillis. Lives here so the chaos harness
        // derives its waits from the same numbers.
        LifecycleBarrierTimeoutMillis int64 = 10000
        SubmittedReleaseGraceMillis   int64 = 5000
        DeferredReleaseScanMillis     int64 = 500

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
