<?php

declare(strict_types=1);

namespace KafkaBus\Core\Tests\Fakes;

use KafkaBus\Core\Consumers\Stoppers\StopperInterface;
use RdKafka\Message;

final class CountingStopper implements StopperInterface
{
    public int $checks = 0;

    public function __construct(private readonly int $stopAfterChecks)
    {
    }

    public function shouldStop(?Message $message = null): bool
    {
        return ++$this->checks > $this->stopAfterChecks;
    }
}
