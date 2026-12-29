<?php

declare(strict_types=1);

namespace KafkaBus\Commiter\Middleware;

use DateInterval;
use DateTimeImmutable;
use InvalidArgumentException;
use KafkaBus\Commiter\Interfaces\PurgeableInterface;
use KafkaBus\Core\Consumers\Messages\ConsumerMessageInterface;
use KafkaBus\Core\Pipelines\PipelineInterface;
use KafkaBus\Core\Receivers\Pipelines\ReceiverPipelineHandler;
use KafkaBus\Core\Receivers\Pipelines\ReceiverPipelineMiddleware;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Throwable;

final readonly class ConsumerPurgeMiddleware implements ReceiverPipelineMiddleware
{
    public function __construct(
        private PurgeableInterface $purgeable,
        private int                $every = 1000,
        private DateInterval       $ttl = new DateInterval('P30D'),
        private LoggerInterface    $logger = new NullLogger(),
    ) {
        if ($this->every < 1) {
            throw new InvalidArgumentException('Purge interval ($every) must be greater than or equal to 1.');
        }
    }

    /**
     * @param PipelineInterface<ConsumerMessageInterface, ReceiverPipelineHandler> $pipeline
     * @return PipelineInterface<ConsumerMessageInterface, ReceiverPipelineHandler>
     */
    public function handle(PipelineInterface $pipeline): PipelineInterface
    {
        $pipeline->continue();

        $message = $pipeline->handler()
            ->target();

        $offset = $message->original()->offset;

        if ($offset < 0 || $offset % $this->every !== 0) {
            return $pipeline;
        }

        $before = (new DateTimeImmutable())->sub($this->ttl);
        $context = [
            'topic_name' => $message->topicName(),
            'partition' => $message->original()->partition,
            'offset' => $offset,
            'before' => $before->format(DATE_ATOM),
        ];

        try {
            $deleted = $this->purgeable->purge($before);

            $this->logger->debug(
                'Purged old commit records',
                [...$context, 'deleted' => $deleted]
            );
        }
        catch (Throwable $exception) {
            $this->logger->error(
                \sprintf('Failed to purge old commit records: %s', $exception->getMessage()),
                [...$context, 'exception' => $exception],
            );
        }

        return $pipeline;
    }
}
