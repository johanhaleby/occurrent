# Restore a RabbitMQ source that refuses a recovering connection

Follow these steps if the source fails to start with an `IllegalArgumentException` that names the queue and asks
for the Java client's own `AutorecoveringConnection`.

1. Find the connection passed to `RabbitMqCloudEventSource.builder(...)` or `RabbitMqDomainEventSource.builder(...)`
   for that queue. Check whether a metrics or tracing wrapper sits around the connection from `ConnectionFactory`.
2. Pass the `AutorecoveringConnection` returned by `ConnectionFactory.newConnection()` directly to the source builder.
   Use that connection with either setting for topology recovery.
3. Restart the application. When the source's subscription is running, check in RabbitMQ that the queue has its
   consumer and that pending deliveries are being handled.
