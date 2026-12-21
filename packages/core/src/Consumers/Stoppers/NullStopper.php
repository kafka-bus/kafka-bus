<?php

declare(strict_types=1);

namespace KafkaBus\Core\Consumers\Stoppers;

final class NullStopper implements StopperInterface
{
    public function shouldStop(): bool
    {
        return false;
    }
}
