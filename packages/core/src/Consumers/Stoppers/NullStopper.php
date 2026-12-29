<?php

declare(strict_types=1);

namespace KafkaBus\Core\Consumers\Stoppers;

use RdKafka\Message;

final class NullStopper implements StopperInterface
{
    public function shouldStop(?Message $message = null): bool
    {
        return false;
    }
}
