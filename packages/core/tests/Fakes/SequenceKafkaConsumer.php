<?php

declare(strict_types=1);

namespace KafkaBus\Core\Tests\Fakes;

use RdKafka\Conf;
use RdKafka\KafkaConsumer;
use RdKafka\Message;
use ReturnTypeWillChange;

/**
 * KafkaConsumer без брокера: первые consume() возвращают заданные сообщения,
 * последующие — RD_KAFKA_RESP_ERR__TIMED_OUT.
 */
final class SequenceKafkaConsumer extends KafkaConsumer
{
    public int $consumeCalls = 0;

    public bool $unsubscribed = false;

    /**
     * @param list<Message> $messages
     */
    public function __construct(private readonly array $messages = [])
    {
        $conf = new Conf();
        $conf->set('group.id', 'kafka-bus-test');

        parent::__construct($conf);
    }

    #[ReturnTypeWillChange]
    public function consume(int $timeout_ms)
    {
        $message = $this->messages[$this->consumeCalls] ?? null;

        $this->consumeCalls++;

        if ($message !== null) {
            return $message;
        }

        $timeout = new Message();
        $timeout->err = RD_KAFKA_RESP_ERR__TIMED_OUT;

        return $timeout;
    }

    #[ReturnTypeWillChange]
    public function subscribe(array $topics)
    {
    }

    #[ReturnTypeWillChange]
    public function unsubscribe()
    {
        $this->unsubscribed = true;
    }

    #[ReturnTypeWillChange]
    public function close()
    {
    }
}
