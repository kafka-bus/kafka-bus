<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Tests;

use DateInterval;
use DateTimeImmutable;
use InvalidArgumentException;
use KafkaBus\Commiter\Interfaces\PurgeableInterface;
use KafkaBus\Commiter\Middleware\ConsumerPurgeMiddleware;
use KafkaBus\Core\Consumers\Messages\ConsumerMessage;
use KafkaBus\Core\Exceptions\Consumers\MessageConsumerNotHandledException;
use KafkaBus\Core\Receivers\Routing\ReceiverBuilder;
use KafkaBus\Core\Receivers\Routing\RouteInfo;
use KafkaBus\Core\Testing\Assertions\TestoAssertionDriver;
use KafkaBus\Core\Testing\BusFaker;
use KafkaBus\Core\Testing\Consumers\MessageFactory;
use KafkaBus\Core\Testing\Messages\ConsumerHandlerFaker;
use KafkaBus\Core\Topics\Topic;
use KafkaBus\Core\Topics\TopicRegistry;
use RuntimeException;
use Testo\Assert;
use Testo\Test;

#[Test]
final class ConsumerPurgeMiddlewareTest
{
    public function purgesOnlyOnMatchingOffsets(): void
    {
        $topics = (new TopicRegistry())
            ->add(new Topic('production.fact.products.1', 'products'));

        $purgeable = new class () implements PurgeableInterface {
            /** @var list<DateTimeImmutable> */
            public array $calls = [];

            public function purge(DateTimeImmutable $before): int
            {
                $this->calls[] = $before;

                return 1;
            }
        };

        $ttl = new DateInterval('P7D');
        $bus = $this->buildBusFaker(
            $topics,
            new ConsumerHandlerFaker(),
            new ConsumerPurgeMiddleware($purgeable, every: 5, ttl: $ttl),
        );

        $startedAt = new DateTimeImmutable();

        foreach ([0, 1, 2, 3, 4, 5, 6, 9, 10] as $offset) {
            $message = MessageFactory::for()
                ->withTopicKey('products', $topics)
                ->withOffset($offset)
                ->make('test-message');

            $bus->dispatch(new ConsumerMessage($message));
        }

        $finishedAt = new DateTimeImmutable();

        Assert::same(\count($purgeable->calls), 3);

        foreach ($purgeable->calls as $before) {
            Assert::true($before >= $startedAt->sub($ttl));
            Assert::true($before <= $finishedAt->sub($ttl));
        }
    }

    public function ignoresNegativeOffsets(): void
    {
        $topics = (new TopicRegistry())
            ->add(new Topic('production.fact.products.1', 'products'));

        $purgeable = new class () implements PurgeableInterface {
            public int $calls = 0;

            public function purge(DateTimeImmutable $before): int
            {
                ++$this->calls;

                return 0;
            }
        };

        $bus = $this->buildBusFaker(
            $topics,
            new ConsumerHandlerFaker(),
            new ConsumerPurgeMiddleware($purgeable, every: 1),
        );

        $message = MessageFactory::for()
            ->withTopicKey('products', $topics)
            ->withOffset(-1)
            ->make('test-message');

        $bus->dispatch(new ConsumerMessage($message));

        Assert::same($purgeable->calls, 0);
    }

    public function doesNotPurgeWhenHandlerFails(): void
    {
        $topics = (new TopicRegistry())
            ->add(new Topic('production.fact.products.1', 'products'));

        $purgeable = new class () implements PurgeableInterface {
            public int $calls = 0;

            public function purge(DateTimeImmutable $before): int
            {
                ++$this->calls;

                return 0;
            }
        };

        $handler = static function (string $message): void {
            throw new RuntimeException($message);
        };

        $bus = $this->buildBusFaker(
            $topics,
            $handler,
            new ConsumerPurgeMiddleware($purgeable, every: 1),
        );

        $message = MessageFactory::for()
            ->withTopicKey('products', $topics)
            ->withOffset(0)
            ->make('boom');

        try {
            $bus->dispatch(new ConsumerMessage($message));
            Assert::fail('Exception was expected');
        }
        catch (MessageConsumerNotHandledException $exception) {
            Assert::same($exception->getPrevious()?->getMessage(), 'boom');
        }

        Assert::same($purgeable->calls, 0);
    }

    #[Assert\ExpectException(InvalidArgumentException::class)]
    public function rejectsNonPositiveInterval(): void
    {
        $purgeable = new class () implements PurgeableInterface {
            public function purge(DateTimeImmutable $before): int
            {
                return 0;
            }
        };

        new ConsumerPurgeMiddleware($purgeable, every: 0);
    }

    private function buildBusFaker(
        TopicRegistry           $topics,
        callable                $handler,
        ConsumerPurgeMiddleware $middleware,
    ): BusFaker {
        return BusFaker::make(
            $topics,
            new TestoAssertionDriver(),
            receiver: ReceiverBuilder::make($topics)
                ->add(new RouteInfo('products', $handler, [$middleware]))
                ->build(),
        );
    }
}
