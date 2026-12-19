<?php

declare(strict_types=1);

namespace KafkaBus\Worker\Stoppers;

use KafkaBus\Core\Consumers\Stoppers\NullStopper;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;

/**
 * Совмещает принудительную остановку воркера (forceStop) с любым другим стоппером.
 */
final class ForceStopper implements StopperInterface
{
    private bool $forceStop = false;

    public function __construct(private readonly StopperInterface $stopper = new NullStopper())
    {
    }

    public function shouldStop(): bool
    {
        return $this->forceStop || $this->stopper->shouldStop();
    }

    public function forceStop(): void
    {
        $this->forceStop = true;
    }
}
