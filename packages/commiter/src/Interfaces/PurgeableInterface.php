<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Interfaces;

use DateTimeImmutable;

interface PurgeableInterface
{
    /**
     * Delete committed records older than the given timestamp.
     *
     * @return int Number of deleted records.
     */
    public function purge(DateTimeImmutable $before): int;
}
