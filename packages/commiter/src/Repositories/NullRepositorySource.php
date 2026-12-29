<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Repositories;

use DateTimeImmutable;
use KafkaBus\Commiter\Attempt;
use KafkaBus\Commiter\Interfaces\PurgeableInterface;
use KafkaBus\Commiter\Interfaces\RepositorySourceInterface;

final readonly class NullRepositorySource implements RepositorySourceInterface, PurgeableInterface
{
    public function get(string $key): ?Attempt
    {
        return null;
    }

    public function increment(string $key): void
    {
    }

    public function commit(string $key): void
    {
    }

    public function purge(DateTimeImmutable $before): int
    {
        return 0;
    }
}
