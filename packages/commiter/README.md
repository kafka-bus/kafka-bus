# Kafka Bus Commiter

Message processing history and idempotency middleware for PHP and Apache Kafka. Skip messages already marked as processed and limit processing attempts using a repository supplied by your application.

The Composer package name is `kafka-bus/commiter` (one `t`). This middleware tracks processing; Kafka offset commits are handled by the consumer or worker.

## Installation

Requires PHP 8.2+ and `ext-rdkafka`. Composer installs Kafka Bus Core and PSR logging interfaces.

```bash
composer require kafka-bus/commiter
```

## Quick start: track processing

Use this when configuring the `$topics` registry and receiver from the [complete quick start](https://github.com/kafka-bus/kafka-bus#quick-start). Pass the resulting `$receiver` to the bus constructor:

```php
use KafkaBus\Commiter\Middleware\ConsumerCommiterMiddleware;
use KafkaBus\Commiter\Repositories\ArrayRepositorySource;
use KafkaBus\Commiter\Repositories\IdempotencyMessageRepository;
use KafkaBus\Core\Receivers\Routing\ReceiverBuilder;
use KafkaBus\Core\Receivers\Routing\RouteInfo;

$repository = new IdempotencyMessageRepository(new ArrayRepositorySource());
$middleware = new ConsumerCommiterMiddleware($repository, maxAttempt: 3);

$receiver = ReceiverBuilder::make($topics)
    ->add(new RouteInfo(
        topicKey: 'orders',
        handler: static function (array $message): void {
            echo 'Processing order ' . $message['order_id'] . PHP_EOL;
        },
        middleware: [$middleware],
    ))->build();
```

`ArrayRepositorySource` is an in-memory example. Its history disappears when the process ends. Use `PgsqlRepositorySource` for persistent history in PostgreSQL across restarts, `NullRepositorySource` to disable persistence (for example, in tests), or implement `RepositorySourceInterface` with your own storage. Define your storage scope per application or consumer group if several independent consumers share a backend.

Available message repositories:

- `IdempotencyMessageRepository` — tracks messages that carry a non-empty `x-idempotency-key` header (keyed by header value + topic name); messages without it are passed through without storing commits or failures.
- `NativeMessageRepository` — always uses the record identity (`topic/partition/offset`).

## Persistent history in PostgreSQL

`PgsqlRepositorySource` stores attempts in PostgreSQL through PDO (`ext-pdo_pgsql`). Create the table before use:

```sql
CREATE TABLE kafka_bus_commits (
    "key" VARCHAR(255) PRIMARY KEY,
    "number" INTEGER NOT NULL DEFAULT 1,
    "commited_at" TIMESTAMP NULL
);
```

```php
use KafkaBus\Commiter\Repositories\IdempotencyMessageRepository;
use KafkaBus\Commiter\Repositories\PgsqlRepositorySource;

$repository = new IdempotencyMessageRepository(new PgsqlRepositorySource($pdo));
```

The table name defaults to `kafka_bus_commits` and can be changed via the second constructor argument (including schema-qualified names such as `public.kafka_bus_commits`).

To remove old committed records, built-in sources implement `PurgeableInterface`:

```php
$deleted = $source->purge(new DateTimeImmutable('-30 days'));
```

You can also run cleanup automatically while consuming via `ConsumerPurgeMiddleware`, which purges once every `$every` offsets (checked via `offset % $every === 0`):

```php
use DateInterval;
use KafkaBus\Commiter\Middleware\ConsumerCommiterMiddleware;
use KafkaBus\Commiter\Middleware\ConsumerPurgeMiddleware;

$middleware = [
    new ConsumerPurgeMiddleware($source, every: 1000, ttl: new DateInterval('P30D')),
    new ConsumerCommiterMiddleware($repository, maxAttempt: 3),
];
```

## Attach an idempotency key

Implement `HasIdempotency` for a deterministic key, or `GenerateRandomIdempotencyKey` to automatically attach a UUIDv7 header per publish, and register the publisher middleware on its route:

```php
use KafkaBus\Commiter\Interfaces\HasIdempotency;
use KafkaBus\Commiter\Middleware\PublisherIdempotencyMiddleware;
use KafkaBus\Core\Publishers\Routing\Options;
use KafkaBus\Messages\JsonMessage;

final class OrderPlaced extends JsonMessage implements HasIdempotency
{
    public function getIdempotencyKey(): string
    {
        return 'order-placed:' . $this['order_id'];
    }
}

// $builder is a PublisherRoutesBuilder configured with your topic registry.
$builder->add(OrderPlaced::class, 'orders', new Options(
    middleware: [new PublisherIdempotencyMiddleware()],
));
```

This snippet also requires `kafka-bus/messages`. Reuse a key only for the same logical event. The header provides application-level identity; it is separate from Kafka producer `enable.idempotence`.

## Processing semantics

- A successful pipeline marks the message processed in the repository.
- A thrown `Throwable` records a failure and propagates to the caller.
- Already processed messages skip the remaining pipeline.
- `maxAttempt` limits processing attempts; the default `-1` leaves attempts unlimited. The middleware does not schedule retries.
- Exceeding the limit skips the pipeline and returns normally. A worker can then commit that record's offset.

Repository tracking alone does not make business writes atomic or guarantee exactly-once processing. Coordinate durable history with business transactions where required.

[Issues and contributions](https://github.com/kafka-bus/kafka-bus) · [Releases](https://github.com/kafka-bus/kafka-bus/releases) · [MIT License](https://github.com/kafka-bus/kafka-bus/blob/HEAD/LICENSE.md).
