<?php

declare(strict_types=1);

namespace KafkaBus\Worker\Stoppers;

use KafkaBus\Core\Consumers\Stoppers\NullStopper;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;
use RdKafka\Message;

/**
 * Совмещает принудительную остановку воркера (forceStop) с любым другим стоппером.
 */
final class ForceStopper implements StopperInterface
{
    private bool $forceStop = false;

    public function __construct(private readonly StopperInterface $stopper = new NullStopper())
    {
    }

    public function shouldStop(?Message $message = null): bool
    {
        return $this->forceStop || $this->stopper->shouldStop($message);
    }

    public function forceStop(): void
    {
        $this->forceStop = true;
    }
}
