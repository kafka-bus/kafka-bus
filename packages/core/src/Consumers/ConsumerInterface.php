<?php

namespace KafkaBus\Core\Consumers;

use KafkaBus\Core\Consumers\Messages\ConsumerMessageInterface;
use KafkaBus\Core\Consumers\Stoppers\NullStopper;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;
use KafkaBus\Core\Exceptions\Consumers\ConsumerException;
use KafkaBus\Core\Topics\Topic;

interface ConsumerInterface
{
    /**
     * Читает сообщения, пока $stopper не запросит остановку.
     * Стоппер проверяется перед каждым чтением: последнее прочитанное сообщение
     * успевает обработаться и закоммититься, после чего генератор завершается.
     *
     * @param list<Topic> $topics
     * @return iterable<ConsumerMessageInterface>
     *
     * @throws ConsumerException
     */
    public function consume(array $topics, StopperInterface $stopper = new NullStopper()): iterable;

    public function commit(ConsumerMessageInterface $consumerMessage): void;
}
