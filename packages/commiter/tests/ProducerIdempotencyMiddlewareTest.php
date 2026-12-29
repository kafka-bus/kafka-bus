<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Tests;

use KafkaBus\Commiter\Interfaces\GenerateRandomIdempotencyKey;
use KafkaBus\Commiter\Interfaces\HasIdempotency;
use KafkaBus\Commiter\Middleware\PublisherIdempotencyMiddleware;
use KafkaBus\Commiter\Repositories\IdempotencyMessageRepository;
use KafkaBus\Core\Producers\Messages\ProducerMessage;
use KafkaBus\Core\Producers\Messages\ProducerMessageInterface;
use KafkaBus\Core\Publishers\PublisherFactory;
use KafkaBus\Core\Publishers\PublisherStreamFactory;
use KafkaBus\Core\Publishers\Routing\Options;
use KafkaBus\Core\Publishers\Routing\PublisherRoutesBuilder;
use KafkaBus\Core\Testing\Assertions\TestoAssertionDriver;
use KafkaBus\Core\Testing\BusFaker;
use KafkaBus\Core\Topics\Topic;
use KafkaBus\Core\Topics\TopicRegistry;
use Ramsey\Uuid\Uuid;
use Testo\Assert;
use Testo\Test;

#[Test]
final class ProducerIdempotencyMiddlewareTest
{
    public function setsHeaderForHasIdempotencyMessage(): void
    {
        $message = new class () implements ProducerMessageInterface, HasIdempotency {
            public function toPayload(): string
            {
                return 'payload';
            }

            public function getIdempotencyKey(): string
            {
                return 'idem-1';
            }
        };

        $busFaker = $this->buildBusFaker($message::class);

        $busFaker->publish($message);

        $busFaker->assertPublished(
            $message::class,
            static fn (ProducerMessage $producerMessage): bool =>
                ($producerMessage->headers[IdempotencyMessageRepository::HEADER_NAME] ?? null) === 'idem-1',
        );
    }

    public function setsGeneratedUuidHeaderForGenerateRandomIdempotencyKeyMessage(): void
    {
        $message = new class () implements ProducerMessageInterface, GenerateRandomIdempotencyKey {
            public function toPayload(): string
            {
                return 'payload';
            }
        };

        $busFaker = $this->buildBusFaker($message::class);

        $busFaker->publish($message);
        $busFaker->publish($message);

        $capturedKeys = [];

        $busFaker->assertPublished(
            $message::class,
            static function (ProducerMessage $producerMessage) use (&$capturedKeys): bool {
                $key = $producerMessage->headers[IdempotencyMessageRepository::HEADER_NAME] ?? null;

                if (! \is_string($key) || ! Uuid::isValid($key)) {
                    return false;
                }

                $capturedKeys[] = $key;

                return true;
            },
        );

        Assert::same(\count($capturedKeys), 2);
        Assert::notSame($capturedKeys[0], $capturedKeys[1]);
    }

    public function prefersExplicitIdempotencyKeyOverGeneratedKey(): void
    {
        $message = new class () implements ProducerMessageInterface, HasIdempotency, GenerateRandomIdempotencyKey {
            public function toPayload(): string
            {
                return 'payload';
            }

            public function getIdempotencyKey(): string
            {
                return 'explicit-key';
            }
        };

        $busFaker = $this->buildBusFaker($message::class);

        $busFaker->publish($message);

        $busFaker->assertPublished(
            $message::class,
            static fn (ProducerMessage $producerMessage): bool =>
                ($producerMessage->headers[IdempotencyMessageRepository::HEADER_NAME] ?? null) === 'explicit-key',
        );
    }

    public function doesNotSetHeaderForRegularMessage(): void
    {
        $message = new class () implements ProducerMessageInterface {
            public function toPayload(): string
            {
                return 'payload';
            }
        };

        $busFaker = $this->buildBusFaker($message::class);

        $busFaker->publish($message);

        $busFaker->assertPublished(
            $message::class,
            static fn (ProducerMessage $producerMessage): bool =>
                ! \array_key_exists(IdempotencyMessageRepository::HEADER_NAME, $producerMessage->headers),
        );
    }

    /**
     * @param class-string<ProducerMessageInterface> $messageClass
     * @return BusFaker
     */
    private function buildBusFaker(string $messageClass): BusFaker
    {
        $topicRegistry = (new TopicRegistry())
            ->add(new Topic('production.fact.products.1', 'products'));

        $routes = PublisherRoutesBuilder::make($topicRegistry)
            ->add($messageClass, 'products', new Options(middleware: [new PublisherIdempotencyMiddleware()]))
            ->build();

        return BusFaker::make(
            $topicRegistry,
            new TestoAssertionDriver(),
            new PublisherFactory(new PublisherStreamFactory(), $routes),
        );
    }
}
