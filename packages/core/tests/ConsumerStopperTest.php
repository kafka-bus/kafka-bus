<?php

declare(strict_types=1);

namespace KafkaBus\Core\Tests;

use KafkaBus\Core\Consumers\Commiters\VoidCommiter;
use KafkaBus\Core\Consumers\Consumer;
use KafkaBus\Core\Consumers\ConsumerHandler;
use KafkaBus\Core\Tests\Fakes\CountingStopper;
use KafkaBus\Core\Tests\Fakes\SequenceKafkaConsumer;
use KafkaBus\Core\Topics\Topic;
use RdKafka\Message;
use Testo\Assert;
use Testo\Test;

#[Test]
final class ConsumerStopperTest
{
    public function stopsReadingOnIdleWhenStopperFires(): void
    {
        $kafka = new SequenceKafkaConsumer();
        $stopper = new CountingStopper(stopAfterChecks: 3);

        $consumer = new Consumer($kafka, new VoidCommiter(), new ConsumerHandler());

        $messages = iterator_to_array($consumer->consume([new Topic('production.fact.products.1', 'products')], $stopper));

        Assert::same($messages, []);
        Assert::same($kafka->consumeCalls, 3);
        Assert::same($stopper->checks, 4);
        Assert::true($kafka->unsubscribed);
    }

    public function processesMessageBeforeStopping(): void
    {
        $message = new Message();
        $message->err = RD_KAFKA_RESP_ERR_NO_ERROR;
        $message->topic_name = 'production.fact.products.1';
        $message->payload = 'test-payload';
        $message->key = 'key';
        $message->partition = 0;
        $message->offset = 0;
        $message->headers = [];

        $kafka = new SequenceKafkaConsumer([$message]);
        $stopper = new CountingStopper(stopAfterChecks: 1);

        $consumer = new Consumer($kafka, new VoidCommiter(), new ConsumerHandler());

        $messages = iterator_to_array($consumer->consume([new Topic('production.fact.products.1', 'products')], $stopper));

        Assert::count($messages, 1);
        Assert::same($messages[0]->payload(), 'test-payload');
        Assert::same($kafka->consumeCalls, 1);
        Assert::true($kafka->unsubscribed);
    }

    public function unsubscribesWhenCallerAbandonsStream(): void
    {
        $message = new Message();
        $message->err = RD_KAFKA_RESP_ERR_NO_ERROR;
        $message->topic_name = 'production.fact.products.1';
        $message->payload = 'test-payload';
        $message->key = 'key';
        $message->partition = 0;
        $message->offset = 0;
        $message->headers = [];

        $kafka = new SequenceKafkaConsumer([$message]);

        $consumer = new Consumer($kafka, new VoidCommiter(), new ConsumerHandler());

        $messages = $consumer->consume([new Topic('production.fact.products.1', 'products')], new CountingStopper(PHP_INT_MAX));

        foreach ($messages as $ignored) {
            break;
        }

        unset($messages);

        Assert::true($kafka->unsubscribed);
    }
}
