<?php

declare(strict_types=1);

namespace KafkaBus\Benchmarks\Fixtures;

use KafkaBus\Core\Consumers\ConsumerInterface;
use KafkaBus\Core\Consumers\Messages\ConsumerMessageInterface;
use KafkaBus\Core\Consumers\Stoppers\NullStopper;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;

/**
 * Консьюмер над готовым массивом сообщений; O(1) на сообщение.
 */
final class ArrayConsumer implements ConsumerInterface
{
    public int $commits = 0;

    /**
     * @param list<ConsumerMessageInterface> $messages
     */
    public function __construct(private readonly array $messages)
    {
    }

    public function consume(array $topics, StopperInterface $stopper = new NullStopper()): iterable
    {
        $lastMessage = null;

        foreach ($this->messages as $message) {
            if ($stopper->shouldStop($lastMessage?->original())) {
                break;
            }

            $lastMessage = $message;

            yield $message;
        }
    }

    public function commit(ConsumerMessageInterface $consumerMessage): void
    {
        $this->commits++;
    }
}
