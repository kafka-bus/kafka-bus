<?php

declare(strict_types=1);

namespace KafkaBus\Core\Consumers\Stoppers;

use RdKafka\Message;

/**
 * Одноразовый режим: дочитывает доступные сообщения и останавливает чтение
 * при первом таймауте от Kafka (RD_KAFKA_RESP_ERR__TIMED_OUT).
 */
final class OnceStopper implements StopperInterface
{
    private bool $stopped = false;

    public function shouldStop(?Message $message = null): bool
    {
        if ($message?->err === RD_KAFKA_RESP_ERR__TIMED_OUT) {
            $this->stopped = true;
        }

        return $this->stopped;
    }

    public function reset(): void
    {
        $this->stopped = false;
    }
}
