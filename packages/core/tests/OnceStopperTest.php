<?php

declare(strict_types=1);

namespace KafkaBus\Core\Tests;

use KafkaBus\Core\Consumers\Commiters\VoidCommiter;
use KafkaBus\Core\Consumers\Consumer;
use KafkaBus\Core\Consumers\ConsumerHandler;
use KafkaBus\Core\Consumers\Stoppers\ChainStopper;
use KafkaBus\Core\Consumers\Stoppers\NullStopper;
use KafkaBus\Core\Consumers\Stoppers\OnceStopper;
use KafkaBus\Core\Testing\Consumers\MessageFactory;
use KafkaBus\Core\Tests\Fakes\SequenceKafkaConsumer;
use KafkaBus\Core\Topics\Topic;
use RdKafka\Message;
use Testo\Assert;
use Testo\Test;

#[Test]
final class OnceStopperTest
{
    public function stopsAfterReadingAllMessagesOnFirstTimeout(): void
    {
        $kafka = new SequenceKafkaConsumer([
            $this->message('first', 0),
            $this->message('second', 1),
        ]);
        $stopper = new OnceStopper();
        $consumer = new Consumer($kafka, new VoidCommiter(), new ConsumerHandler());

        $messages = iterator_to_array(
            $consumer->consume([new Topic('production.fact.products.1', 'products')], $stopper)
        );

        Assert::count($messages, 2);
        Assert::same($messages[0]->payload(), 'first');
        Assert::same($messages[1]->payload(), 'second');
        Assert::same($kafka->consumeCalls, 3);
        Assert::true($stopper->shouldStop());
        Assert::true($kafka->unsubscribed);
    }

    public function stopsOnEmptyTopicAfterFirstTimeout(): void
    {
        $kafka = new SequenceKafkaConsumer();
        $stopper = new OnceStopper();
        $consumer = new Consumer($kafka, new VoidCommiter(), new ConsumerHandler());

        $messages = iterator_to_array(
            $consumer->consume([new Topic('production.fact.products.1', 'products')], $stopper)
        );

        Assert::same($messages, []);
        Assert::same($kafka->consumeCalls, 1);
        Assert::true($stopper->shouldStop());
        Assert::true($kafka->unsubscribed);
    }

    public function worksInsideChainStopper(): void
    {
        $kafka = new SequenceKafkaConsumer([$this->message('only', 0)]);
        $stopper = new ChainStopper([new NullStopper(), new OnceStopper()]);
        $consumer = new Consumer($kafka, new VoidCommiter(), new ConsumerHandler());

        $messages = iterator_to_array(
            $consumer->consume([new Topic('production.fact.products.1', 'products')], $stopper)
        );

        Assert::count($messages, 1);
        Assert::same($messages[0]->payload(), 'only');
        Assert::same($kafka->consumeCalls, 2);
        Assert::true($stopper->shouldStop());
    }

    public function canBeResetAfterStopping(): void
    {
        $stopper = new OnceStopper();

        $timeout = new Message();
        $timeout->err = RD_KAFKA_RESP_ERR__TIMED_OUT;

        Assert::true($stopper->shouldStop($timeout));
        Assert::true($stopper->shouldStop());

        $stopper->reset();
        Assert::false($stopper->shouldStop());
    }

    private function message(string $payload, int $offset): Message
    {
        return MessageFactory::for()
            ->withTopicKey('production.fact.products.1')
            ->withOffset($offset)
            ->make($payload);
    }
}
