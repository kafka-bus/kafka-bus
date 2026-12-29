<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Repositories;

use KafkaBus\Commiter\Attempt;
use KafkaBus\Commiter\Interfaces\ConsumerMessageRepositoryInterface;
use KafkaBus\Commiter\Interfaces\RepositorySourceInterface;
use KafkaBus\Core\Consumers\Messages\ConsumerMessageInterface;

final readonly class IdempotencyMessageRepository implements ConsumerMessageRepositoryInterface
{
    public const HEADER_NAME = 'x-idempotency-key';

    public function __construct(
        private RepositorySourceInterface $source,
    ) {
    }

    public function attempt(ConsumerMessageInterface $message): Attempt
    {
        $key = $this->getKey($message)
            ?? $message->msgId();

        return $this->source->get($key)
            ?? new Attempt($key);
    }

    public function commit(ConsumerMessageInterface $message): void
    {
        if (\is_null($key = $this->getKey($message))) {
            return;
        }

        $this->source->commit($key);
    }

    public function failed(ConsumerMessageInterface $message): void
    {
        if (\is_null($key = $this->getKey($message))) {
            return;
        }

        $this->source->increment($key);
    }

    private function getKey(ConsumerMessageInterface $message): ?string
    {
        $value = $message->headers()[self::HEADER_NAME] ?? null;

        if ($value === null || $value === '') {
            return null;
        }

        return "{$value}-{$message->topicName()}";
    }
}
