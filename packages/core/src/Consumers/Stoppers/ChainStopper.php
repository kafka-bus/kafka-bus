<?php

declare(strict_types=1);

namespace KafkaBus\Core\Consumers\Stoppers;

use RdKafka\Message;

/**
 * Останавливает чтение, если сработал любой из стопперов.
 * Позволяет совместить режимы: периодический RedisStopper + мгновенный SignalStopper.
 */
final readonly class ChainStopper implements StopperInterface
{
    /**
     * @param list<StopperInterface> $stoppers
     */
    public function __construct(private array $stoppers)
    {
    }

    public function shouldStop(?Message $message = null): bool
    {
        foreach ($this->stoppers as $stopper) {
            if ($stopper->shouldStop($message)) {
                return true;
            }
        }

        return false;
    }
}
