# Restore a RabbitMQ source that fails to start or stops consuming after recovery

Follow these steps if startup throws an `IllegalArgumentException` that names the queue and asks for the Java
client's own `AutorecoveringConnection`. The startup check throws when a connection wrapper or its channel implements
`Recoverable`.

Follow the same steps if the source starts but consumes nothing after a recovery with topology recovery off. A
wrapper that exposes only `Connection` and returns wrappers that expose only `Channel` passes the startup check
even if the client underneath recovers.

1. Find the connection passed to `RabbitMqCloudEventSource.builder(...)` or `RabbitMqDomainEventSource.builder(...)`
   for that queue. Check whether a metrics or tracing wrapper wraps the connection from `ConnectionFactory`.
2. Pass the `AutorecoveringConnection` returned by `ConnectionFactory.newConnection()` directly to the source builder.
   Use that connection with either setting for topology recovery.
3. Restart the application. When the source's subscription is running, check in RabbitMQ that the queue has its
   consumer and that pending deliveries are being handled.

If you keep wrappers that expose only `Connection` and `Channel`, leave topology recovery on so the client
restores the consumer. The duplicate consumer tag risk with those wrappers is described in the
[RabbitMQ upgrade guide](../migration/upgrading-to-0.35.0.md#wrapped-rabbitmq-connections-with-automatic-recovery).
