<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Tests\Repositories;

use KafkaBus\Commiter\Repositories\ArrayRepositorySource;
use KafkaBus\Commiter\Repositories\IdempotencyMessageRepository;
use KafkaBus\Core\Consumers\Messages\ConsumerMessage;
use KafkaBus\Core\Testing\Consumers\MessageFactory;
use Testo\Assert;
use Testo\Test;

#[Test]
final class IdempotencyMessageRepositoryTest
{
    public function usesHeaderKeyAndDelegatesToSource(): void
    {
        $source = new ArrayRepositorySource();
        $repository = new IdempotencyMessageRepository($source);

        $message = new ConsumerMessage(
            MessageFactory::for()
                ->withTopicKey('products')
                ->withHeaders([IdempotencyMessageRepository::HEADER_NAME => 'order-123'])
                ->make('payload')
        );

        Assert::same($repository->attempt($message)->key, 'order-123-products');
        Assert::same($repository->attempt($message)->number, 1);

        $repository->failed($message);
        Assert::same($source->get('order-123-products')?->number, 2);
        Assert::same($repository->attempt($message)->number, 2);

        $repository->commit($message);
        Assert::same($source->get('order-123-products')?->number, 2);
        Assert::notNull($source->get('order-123-products')?->commitedAt);
    }

    public function ignoresMessagesWithoutIdempotencyHeader(): void
    {
        $source = new ArrayRepositorySource();
        $repository = new IdempotencyMessageRepository($source);

        $message = new ConsumerMessage(
            MessageFactory::for()
                ->withTopicKey('products')
                ->withHeaders(['foo' => 'bar'])
                ->make('payload')
        );

        $repository->failed($message);
        $repository->commit($message);

        Assert::null($source->get($message->msgId()));

        $attempt = $repository->attempt($message);
        Assert::same($attempt->key, $message->msgId());
        Assert::same($attempt->number, 1);
        Assert::null($attempt->commitedAt);
    }

    public function ignoresMessagesWithNullOrEmptyIdempotencyHeader(): void
    {
        $source = new ArrayRepositorySource();
        $repository = new IdempotencyMessageRepository($source);

        foreach ([null, ''] as $headerValue) {
            $message = new ConsumerMessage(
                MessageFactory::for()
                    ->withTopicKey('products')
                    ->withHeaders([IdempotencyMessageRepository::HEADER_NAME => $headerValue])
                    ->make('payload')
            );

            $repository->failed($message);
            $repository->commit($message);

            Assert::null($source->get('-products'));

            $attempt = $repository->attempt($message);
            Assert::same($attempt->key, $message->msgId());
            Assert::same($attempt->number, 1);
            Assert::null($attempt->commitedAt);
        }
    }
}
