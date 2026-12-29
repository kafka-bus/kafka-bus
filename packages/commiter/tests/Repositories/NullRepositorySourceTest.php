<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Tests\Repositories;

use DateTimeImmutable;
use KafkaBus\Commiter\Repositories\NullRepositorySource;
use Testo\Assert;
use Testo\Test;

#[Test]
final class NullRepositorySourceTest
{
    public function neverStoresAttemptsOrCommits(): void
    {
        $source = new NullRepositorySource();

        Assert::null($source->get('key-1'));

        $source->increment('key-1');
        Assert::null($source->get('key-1'));

        $source->commit('key-1');
        Assert::null($source->get('key-1'));

        Assert::same($source->purge(new DateTimeImmutable()), 0);
    }
}
