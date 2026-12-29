<?php

declare(strict_types=1);

namespace KafkaBus\Core\Consumers\Stoppers;

use RdKafka\Message;
use RuntimeException;

/**
 * Режим drain: останавливает чтение сразу после получения сигнала (SIGTERM при деплое в Kubernetes).
 * Текущее сообщение успевает обработаться и закоммититься. Требует ext-pcntl.
 */
final class SignalStopper implements StopperInterface
{
    private bool $stopped = false;

    /**
     * @param list<int> $signals Сигналы остановки; по умолчанию SIGTERM и SIGINT
     */
    public function __construct(array $signals = [])
    {
        if (! \function_exists('pcntl_signal')) {
            throw new RuntimeException('SignalStopper requires the pcntl extension.');
        }

        $signals = $signals === [] ? [SIGTERM, SIGINT] : $signals;

        pcntl_async_signals(true);

        foreach ($signals as $signal) {
            pcntl_signal($signal, function (): void {
                $this->stopped = true;
            });
        }
    }

    public function shouldStop(?Message $message = null): bool
    {
        return $this->stopped;
    }
}
