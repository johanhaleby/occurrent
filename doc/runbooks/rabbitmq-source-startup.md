# Restore a RabbitMQ source that fails at startup or during recovery

Follow these steps if startup throws an `IllegalArgumentException` that names the queue and asks for the Java
client's own `AutorecoveringConnection`. The startup check throws when a connection wrapper or its channel implements
`Recoverable`.

Follow the same steps if your connection and channel wrappers hide `Recoverable`. The source can start without
consumer recovery listeners.

With topology recovery off, the source stops consuming after a recovery. With topology recovery on, the client can
send a consumer tag the recovered channel already accepted. RabbitMQ can close the shared connection with 530 and
disconnect every consumer on it.

1. Find the connection passed to `RabbitMqCloudEventSource.builder(...)` or `RabbitMqDomainEventSource.builder(...)`
   for that queue. Check whether a metrics or tracing wrapper wraps the connection from `ConnectionFactory`.
2. Pass the `AutorecoveringConnection` returned by `ConnectionFactory.newConnection()` directly to the source builder.
   This is the supported setup for automatic recovery with either topology recovery setting. If you configure a
   recovery condition, set it on the `ConnectionFactory`. The client evaluates it, and the source stops if the
   client finishes handling the shutdown and leaves the channel closed.
3. Restart the application. When the source's subscription is running, check in RabbitMQ that the queue has its
   consumer and that pending deliveries are being handled.

See the [RabbitMQ upgrade guide](../migration/upgrading-to-0.35.0.md#wrapped-rabbitmq-connections-with-automatic-recovery).
