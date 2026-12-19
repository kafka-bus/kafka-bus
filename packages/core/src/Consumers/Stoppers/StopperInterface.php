<?php

declare(strict_types=1);

namespace KafkaBus\Core\Consumers\Stoppers;

interface StopperInterface
{
    public function shouldStop(): bool;
}
