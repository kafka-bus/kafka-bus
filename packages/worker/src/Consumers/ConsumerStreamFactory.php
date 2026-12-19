<?php

namespace KafkaBus\Worker\Consumers;

use KafkaBus\Core\Connections\ConnectionInterface;
use KafkaBus\Core\Consumers\ConsumerConfig;
use KafkaBus\Core\Consumers\Messages\ConsumerMessageInterface;
use KafkaBus\Core\Consumers\Stoppers\NullStopper;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;

final readonly class ConsumerStreamFactory implements ConsumerStreamFactoryInterface
{
    public function __construct(private StopperInterface $stopper = new NullStopper())
    {
    }

    /**
     * @param ConnectionInterface $connection
     * @param ConsumerConfig $config
     * @param callable(ConsumerMessageInterface $message): void $dispatcher
     * @return ConsumerStreamInterface
     */
    public function create(ConnectionInterface $connection, ConsumerConfig $config, callable $dispatcher): ConsumerStreamInterface
    {
        return new ConsumerStream(
            $connection->createConsumer($config),
            $dispatcher,
            $this->stopper,
        );
    }
}
