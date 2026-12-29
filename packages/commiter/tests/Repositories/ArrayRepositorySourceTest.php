<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Tests\Repositories;

use DateTimeImmutable;
use KafkaBus\Commiter\Repositories\ArrayRepositorySource;
use Testo\Assert;
use Testo\Test;

#[Test]
final class ArrayRepositorySourceTest
{
    public function canIncrementAndCommit(): void
    {
        $source = new ArrayRepositorySource();

        Assert::null($source->get('key-1'));

        $source->increment('key-1');

        Assert::same($source->get('key-1')?->number, 2);
        Assert::null($source->get('key-1')?->commitedAt);

        $source->increment('key-1');

        Assert::same($source->get('key-1')?->number, 3);
        Assert::null($source->get('key-1')?->commitedAt);

        $source->commit('key-1');

        Assert::same($source->get('key-1')?->number, 3);
        Assert::notNull($source->get('key-1')?->commitedAt);
    }

    public function canPurgeOldCommittedRecords(): void
    {
        $source = new ArrayRepositorySource();

        $source->increment('uncommitted');
        $source->commit('old');

        usleep(1_000);
        $cutoff = new DateTimeImmutable();
        usleep(1_000);

        $source->commit('recent');

        Assert::same($source->purge($cutoff), 1);
        Assert::null($source->get('old'));
        Assert::notNull($source->get('recent'));
        Assert::notNull($source->get('uncommitted'));
    }
}
