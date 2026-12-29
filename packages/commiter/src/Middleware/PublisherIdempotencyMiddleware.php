<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Middleware;

use KafkaBus\Commiter\Interfaces\GenerateRandomIdempotencyKey;
use KafkaBus\Commiter\Interfaces\HasIdempotency;
use KafkaBus\Commiter\Repositories\IdempotencyMessageRepository;
use KafkaBus\Core\Pipelines\PipelineInterface;
use KafkaBus\Core\Producers\Messages\ProducerMessage;
use KafkaBus\Core\Publishers\Pipelines\PublisherPipelineHandler;
use KafkaBus\Core\Publishers\Pipelines\PublisherPipelineMiddleware;
use Ramsey\Uuid\UuidFactory;

final readonly class PublisherIdempotencyMiddleware implements PublisherPipelineMiddleware
{
    public function __construct(
        private UuidFactory $uuidFactory = new UuidFactory(),
    ) {
    }

    /**
     * @param PipelineInterface<ProducerMessage, PublisherPipelineHandler> $pipeline
     * @return PipelineInterface<ProducerMessage, PublisherPipelineHandler>
     */
    public function handle(PipelineInterface $pipeline): PipelineInterface
    {
        $message = $pipeline->handler()
            ->target();

        $key = match (true) {
            $message instanceof HasIdempotency => $message->getIdempotencyKey(),
            $message instanceof GenerateRandomIdempotencyKey => $this->uuidFactory->uuid7()->toString(),
            default => null,
        };

        if ($key !== null) {
            $pipeline->handler()
                ->withHeader(IdempotencyMessageRepository::HEADER_NAME, $key);
        }

        return $pipeline->continue();
    }
}
