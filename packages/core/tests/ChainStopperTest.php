<?php

declare(strict_types=1);

namespace KafkaBus\Core\Tests;

use KafkaBus\Core\Consumers\Stoppers\ChainStopper;
use KafkaBus\Core\Tests\Fakes\CountingStopper;
use Testo\Assert;
use Testo\Test;

#[Test]
final class ChainStopperTest
{
    public function stopsWhenAnyStopperFires(): void
    {
        $never = new CountingStopper(PHP_INT_MAX);
        $always = new CountingStopper(0);

        Assert::false((new ChainStopper([]))->shouldStop());
        Assert::false((new ChainStopper([$never, $never]))->shouldStop());
        Assert::true((new ChainStopper([$never, $always]))->shouldStop());
    }
}
