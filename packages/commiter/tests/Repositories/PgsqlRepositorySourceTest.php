<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Tests\Repositories;

use DateTimeImmutable;
use InvalidArgumentException;
use KafkaBus\Commiter\Repositories\PgsqlRepositorySource;
use PDO;
use PDOException;
use Testo\Assert;
use Testo\Core\Exception\SkipTest;
use Testo\Test;

#[Test]
final class PgsqlRepositorySourceTest
{
    public function canIncrementAndCommit(): void
    {
        $pdo = $this->connect();
        $table = $this->createTable($pdo);
        $source = new PgsqlRepositorySource($pdo, $table);

        try {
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
        finally {
            $this->dropTable($pdo, $table);
        }
    }

    public function commitMarksNewKeyAsProcessed(): void
    {
        $pdo = $this->connect();
        $table = $this->createTable($pdo);
        $source = new PgsqlRepositorySource($pdo, $table);

        try {
            $source->commit('key-1');

            Assert::same($source->get('key-1')?->number, 1);
            Assert::notNull($source->get('key-1')?->commitedAt);
        }
        finally {
            $this->dropTable($pdo, $table);
        }
    }

    public function incrementPreservesCommitedAt(): void
    {
        $pdo = $this->connect();
        $table = $this->createTable($pdo);
        $source = new PgsqlRepositorySource($pdo, $table);

        try {
            $source->commit('key-1');
            $source->increment('key-1');

            Assert::same($source->get('key-1')?->number, 2);
            Assert::notNull($source->get('key-1')?->commitedAt);
        }
        finally {
            $this->dropTable($pdo, $table);
        }
    }

    public function canPurgeOldCommittedRecords(): void
    {
        $pdo = $this->connect();
        $table = $this->createTable($pdo);
        $source = new PgsqlRepositorySource($pdo, $table);

        try {
            $source->increment('uncommitted');
            $pdo->exec(\sprintf(
                'INSERT INTO "%s" ("key", "number", "commited_at") VALUES (\'old\', 1, \'2025-01-01 00:00:00\'), (\'recent\', 1, \'2026-01-01 00:00:00\')',
                $table,
            ));

            $deleted = $source->purge(new DateTimeImmutable('2025-06-01 00:00:00'));

            Assert::same($deleted, 1);
            Assert::null($source->get('old'));
            Assert::notNull($source->get('recent'));
            Assert::notNull($source->get('uncommitted'));
        }
        finally {
            $this->dropTable($pdo, $table);
        }
    }

    #[Assert\ExpectException(InvalidArgumentException::class)]
    public function rejectsNonPgsqlDriver(): void
    {
        new PgsqlRepositorySource($this->fakePdo('mysql'));
    }

    #[Assert\ExpectException(InvalidArgumentException::class)]
    public function rejectsInvalidTableName(): void
    {
        new PgsqlRepositorySource($this->fakePdo('pgsql'), 'kafka_bus_commits; DROP TABLE users');
    }

    private function fakePdo(string $driver): PDO
    {
        return new class ($driver) extends PDO {
            public function __construct(private readonly string $driver)
            {
            }

            public function getAttribute(int $attribute): mixed
            {
                return $attribute === PDO::ATTR_DRIVER_NAME ? $this->driver : null;
            }
        };
    }

    private function connect(): PDO
    {
        if (! \extension_loaded('pdo_pgsql')) {
            throw new SkipTest('pdo_pgsql extension is not available');
        }

        try {
            return new PDO('pgsql:host=127.0.0.1;port=5432;dbname=postgres', 'postgres', 'postgres');
        }
        catch (PDOException $exception) {
            throw new SkipTest('PostgreSQL server is not available: ' . $exception->getMessage());
        }
    }

    private function createTable(PDO $pdo): string
    {
        $table = 'kafka_bus_commits_test_' . bin2hex(random_bytes(4));

        $pdo->exec(\sprintf(
            'CREATE TABLE "%s" ("key" VARCHAR(255) PRIMARY KEY, "number" INTEGER NOT NULL DEFAULT 1, "commited_at" TIMESTAMP NULL)',
            $table
        ));

        return $table;
    }

    private function dropTable(PDO $pdo, string $table): void
    {
        $pdo->exec(\sprintf('DROP TABLE "%s"', $table));
    }
}
