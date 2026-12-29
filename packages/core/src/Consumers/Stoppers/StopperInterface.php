<?php

declare(strict_types=1);

namespace KafkaBus\Core\Consumers\Stoppers;

use RdKafka\Message;

interface StopperInterface
{
    public function shouldStop(?Message $message = null): bool;
}
