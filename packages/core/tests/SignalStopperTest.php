<?php

declare(strict_types=1);

namespace KafkaBus\Core\Tests;

use KafkaBus\Core\Consumers\Stoppers\SignalStopper;
use Testo\Assert;
use Testo\Core\Exception\SkipTest;
use Testo\Test;

#[Test]
final class SignalStopperTest
{
    public function stopsAfterSignal(): void
    {
        if (! \extension_loaded('pcntl') || ! \extension_loaded('posix')) {
            throw new SkipTest('pcntl and posix extensions are not available');
        }

        $stopper = new SignalStopper([SIGTERM]);

        Assert::false($stopper->shouldStop());

        posix_kill(posix_getpid(), SIGTERM);
        pcntl_signal_dispatch();

        Assert::true($stopper->shouldStop());
    }
}
