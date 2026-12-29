<?php

namespace KafkaBus\Worker\Consumers;

use KafkaBus\Core\Consumers\ConsumerInterface;
use KafkaBus\Core\Consumers\Messages\ConsumerMessageInterface;
use KafkaBus\Core\Consumers\Stoppers\NullStopper;
use KafkaBus\Core\Consumers\Stoppers\StopperInterface;
use KafkaBus\Worker\Stoppers\ForceStopper;

final class ConsumerStream implements ConsumerStreamInterface
{
    private ForceStopper $stopper;

    /**
     * @param ConsumerInterface $consumer
     * @param callable(ConsumerMessageInterface $message): void $dispatcher
     * @param StopperInterface $stopper
     */
    public function __construct(
        protected ConsumerInterface $consumer,
        protected mixed $dispatcher,
        StopperInterface $stopper = new NullStopper(),
    ) {
        $this->stopper = new ForceStopper($stopper);
    }

    public function listen(array $topics): void
    {
        if ($this->stopper->shouldStop()) {
            return;
        }

        $messages = $this->consumer->consume($topics, $this->stopper);

        foreach ($messages as $message) {
            \call_user_func($this->dispatcher, $message);

            $this->consumer->commit($message);
        }
    }

    public function shouldStop(): bool
    {
        return $this->stopper->shouldStop();
    }

    public function forceStop(): void
    {
        $this->stopper->forceStop();
    }
}
