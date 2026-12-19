<?php

namespace KafkaBus\Core\Consumers;

use KafkaBus\Core\Consumers\Commiters\CommiterInterface;
use KafkaBus\Core\Consumers\Messages\ConsumerMessageConverter;
use KafkaBus\Core\Consumers\Messages\ConsumerMessageInterface;
use KafkaBus\Core\Consumers\Stoppers\NullStopper;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;
use KafkaBus\Core\Exceptions\Consumers\ConsumerException;
use KafkaBus\Core\Exceptions\Consumers\ErrorConsumerException;
use KafkaBus\Core\Topics\Topic;
use KafkaBus\Core\Utils\RetryRepeater;
use RdKafka\Exception;
use RdKafka\KafkaConsumer;
use Throwable;

class Consumer implements ConsumerInterface
{
    protected ConsumerMessageConverter $consumerMessageNormalizer;

    private bool $subscribed = false;

    /**
     * @param KafkaConsumer $consumer
     * @param CommiterInterface $commiter
     * @param RetryRepeater $retryRepeater
     * @param int $consumerTimeout
     */
    public function __construct(
        protected KafkaConsumer          $consumer,
        protected CommiterInterface      $commiter,
        private ConsumerHandlerInterface $handler,
        protected RetryRepeater          $retryRepeater = new RetryRepeater(),
        protected int                    $consumerTimeout = 2000,
    ) {
        $this->consumerMessageNormalizer = new ConsumerMessageConverter();
    }

    public function getConcrete(): KafkaConsumer
    {
        return $this->consumer;
    }

    public function __destruct()
    {
        $this->consumer->close();
    }

    /**
     * @param list<Topic> $topics
     * @return iterable<ConsumerMessageInterface>
     *
     * @throws ConsumerException
     * @throws Exception
     * @throws ErrorConsumerException
     */
    public function consume(array $topics, StopperInterface $stopper = new NullStopper()): iterable
    {
        $this->subscribe(array_column($topics, 'name'));

        try {
            do {
                if ($stopper->shouldStop()) {
                    break;
                }

                try {
                    $message = $this->consumer
                        ->consume($this->consumerTimeout);

                    // @phpstan-ignore-next-line support rdkafka 7.x
                    $error = \is_null($message)
                        ? RD_KAFKA_RESP_ERR__TIMED_OUT
                        : $message->err;

                    switch ($error) {
                        case RD_KAFKA_RESP_ERR_NO_ERROR:
                            yield $this->consumerMessageNormalizer->fromKafka($message);
                            break;
                        case RD_KAFKA_RESP_ERR__PARTITION_EOF:
                        case RD_KAFKA_RESP_ERR__TIMED_OUT:
                            $this->handler->throwIfError();
                            break;
                        default:
                            throw new ErrorConsumerException($error);
                    }
                }
                catch (Exception $exception) {
                    throw new ConsumerException($exception->getMessage(), $exception->getCode(), $exception);
                }
            }
            while (true);
        }
        finally {
            $this->unsubscribe();
        }
    }

    /**
     * @param ConsumerMessageInterface $consumerMessage
     * @return void
     *
     * @throws Throwable
     */
    public function commit(ConsumerMessageInterface $consumerMessage): void
    {
        $this->retryRepeater
            ->execute(fn () => $this->commiter->commit($consumerMessage));
    }

    /**
     * @param list<string> $topicNames
     * @return void
     *
     * @throws Exception
     */
    public function subscribe(array $topicNames): void
    {
        $this->unsubscribe();

        $this->consumer->subscribe($topicNames);
        $this->subscribed = true;
    }

    /**
     * @return void

     * @throws Exception
     */
    private function unsubscribe(): void
    {
        if ($this->subscribed) {
            $this->consumer->unsubscribe();
            $this->subscribed = false;
        }
    }
}
