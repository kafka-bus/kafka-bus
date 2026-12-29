<?php

declare(strict_types=1);

namespace KafkaBus\Worker\Tests;

use KafkaBus\Core\Consumers\Stoppers\OnceStopper;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;
use KafkaBus\Core\Testing\Consumers\MessageFactory;
use KafkaBus\Worker\Stoppers\ForceStopper;
use RdKafka\Message;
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

            public function shouldStop(?Message $message = null): bool
            {
                return $this->stopped;
            }
        };

        $stopper = new ForceStopper($inner);

        Assert::false($stopper->shouldStop());

        $inner->stopped = true;

        Assert::true($stopper->shouldStop());
    }

    public function forwardsMessageToWrappedStopper(): void
    {
        $stopper = new ForceStopper(new OnceStopper());
        $message = MessageFactory::for()->make('payload');

        $timeout = new Message();
        $timeout->err = RD_KAFKA_RESP_ERR__TIMED_OUT;

        Assert::false($stopper->shouldStop($message));
        Assert::true($stopper->shouldStop($timeout));
    }
}
