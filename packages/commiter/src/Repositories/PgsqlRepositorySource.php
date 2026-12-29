<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Repositories;

use DateTimeImmutable;
use InvalidArgumentException;
use KafkaBus\Commiter\Attempt;
use KafkaBus\Commiter\Interfaces\PurgeableInterface;
use KafkaBus\Commiter\Interfaces\RepositorySourceInterface;
use PDO;

final readonly class PgsqlRepositorySource implements RepositorySourceInterface, PurgeableInterface
{
    private const TABLE_PATTERN = '/^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)?$/';

    private string $table;

    public function __construct(
        private PDO $pdo,
        string $table = 'kafka_bus_commits',
    ) {
        $driver = $pdo->getAttribute(PDO::ATTR_DRIVER_NAME);

        if ($driver !== 'pgsql') {
            throw new InvalidArgumentException(\sprintf(
                'PgsqlRepositorySource requires a PostgreSQL (pgsql) PDO connection, got "%s".',
                \is_string($driver) ? $driver : get_debug_type($driver),
            ));
        }

        if (preg_match(self::TABLE_PATTERN, $table) !== 1) {
            throw new InvalidArgumentException(\sprintf('Invalid table name "%s".', $table));
        }

        $this->table = implode('.', array_map(
            static fn (string $part): string => \sprintf('"%s"', $part),
            explode('.', $table),
        ));
    }

    public function get(string $key): ?Attempt
    {
        $statement = $this->pdo->prepare(\sprintf('SELECT "number", "commited_at" FROM %s WHERE "key" = ?', $this->table));
        $statement->execute([$key]);

        /** @var array{number: int|string, commited_at: string|null}|false $row */
        $row = $statement->fetch(PDO::FETCH_ASSOC);

        if ($row === false) {
            return null;
        }

        return new Attempt(
            key: $key,
            number: (int) $row['number'],
            commitedAt: $row['commited_at'] !== null ? new DateTimeImmutable($row['commited_at']) : null,
        );
    }

    public function increment(string $key): void
    {
        $this->pdo->prepare(
            \sprintf(
                'INSERT INTO %s AS t ("key", "number", "commited_at") VALUES (?, 2, NULL) ON CONFLICT ("key") DO UPDATE SET "number" = t."number" + 1',
                $this->table,
            )
        )->execute([$key]);
    }

    public function commit(string $key): void
    {
        $this->pdo->prepare(
            \sprintf(
                'INSERT INTO %s ("key", "number", "commited_at") VALUES (?, 1, NOW()) ON CONFLICT ("key") DO UPDATE SET "commited_at" = NOW()',
                $this->table,
            )
        )->execute([$key]);
    }

    public function purge(DateTimeImmutable $before): int
    {
        $statement = $this->pdo->prepare(
            \sprintf('DELETE FROM %s WHERE "commited_at" IS NOT NULL AND "commited_at" < ?', $this->table)
        );
        $statement->execute([$before->format('Y-m-d H:i:s.u')]);

        return $statement->rowCount();
    }
}
