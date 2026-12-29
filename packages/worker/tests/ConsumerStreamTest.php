<?php

declare(strict_types=1);

namespace KafkaBus\Worker\Tests;

use KafkaBus\Core\Consumers\ConsumerConfig;
use KafkaBus\Core\Consumers\Messages\ConsumerMessageInterface;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;
use KafkaBus\Core\Testing\Connections\ConnectionFaker;
use KafkaBus\Core\Testing\Consumers\MessageFactory;
use KafkaBus\Core\Topics\Topic;
use KafkaBus\Worker\Consumers\ConsumerStream;
use RdKafka\Message;
use Testo\Assert;
use Testo\Test;

#[Test]
final class ConsumerStreamTest
{
    public function forceStopStopsAfterCurrentMessageIsCommitted(): void
    {
        $connection = new ConnectionFaker();
        $connection->addMessage(MessageFactory::for()->withTopicKey('orders')->make('first'));
        $connection->addMessage(MessageFactory::for()->withTopicKey('orders')->make('second'));

        $dispatched = 0;
        $stream = null;

        $stream = new ConsumerStream(
            $connection->createConsumer(new ConsumerConfig()),
            function (ConsumerMessageInterface $message) use (&$stream, &$dispatched): void {
                $dispatched++;
                $stream->forceStop();
            },
        );

        Assert::false($stream->shouldStop());

        $stream->listen([new Topic('events.orders.1', 'orders')]);

        Assert::same($dispatched, 1);
        Assert::count($connection->committedMessages['orders'], 1);
        Assert::true($stream->shouldStop());
    }

    public function wrappedStopperStopsBeforeReading(): void
    {
        $connection = new ConnectionFaker();
        $connection->addMessage(MessageFactory::for()->withTopicKey('orders')->make('first'));

        $always = new class () implements StopperInterface {
            public function shouldStop(?Message $message = null): bool
            {
                return true;
            }
        };

        $dispatched = 0;

        $stream = new ConsumerStream(
            $connection->createConsumer(new ConsumerConfig()),
            function (ConsumerMessageInterface $message) use (&$dispatched): void {
                $dispatched++;
            },
            $always,
        );

        Assert::true($stream->shouldStop());

        $stream->listen([new Topic('events.orders.1', 'orders')]);

        Assert::same($dispatched, 0);
        Assert::same($connection->committedMessages, []);
    }
}
