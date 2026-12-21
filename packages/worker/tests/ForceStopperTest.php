<?php

declare(strict_types=1);

namespace KafkaBus\Worker\Tests;

use KafkaBus\Core\Consumers\Stoppers\StopperInterface;
use KafkaBus\Worker\Stoppers\ForceStopper;
use Testo\Assert;
use Testo\Test;

#[Test]
final class ForceStopperTest
{
    public function stopsWhenForced(): void
    {
        $stopper = new ForceStopper();

        Assert::false($stopper->shouldStop());

        $stopper->forceStop();

        Assert::true($stopper->shouldStop());
    }

    public function stopsWhenWrappedStopperFires(): void
    {
        $inner = new class () implements StopperInterface {
            public bool $stopped = false;

            public function shouldStop(): bool
            {
                return $this->stopped;
            }
        };

        $stopper = new ForceStopper($inner);

        Assert::false($stopper->shouldStop());

        $inner->stopped = true;

        Assert::true($stopper->shouldStop());
    }
}
