<?php

declare(strict_types=1);

namespace KafkaBus\Core\Consumers\Stoppers;

use Psr\Log\LoggerInterface;
use RdKafka\Message;
use Redis;
use RedisException;

/**
 * Периодический режим: проверяет общий ключ остановки не чаще, чем раз в $checkInterval секунд.
 * Один ключ останавливает все консюмеры, которые его проверяют.
 */
final class RedisStopper implements StopperInterface
{
    private float $lastCheckAt = 0.0;

    private bool $stopped = false;

    /**
     * @param Redis $redis
     * @param string $key Общий ключ остановки
     * @param float $checkInterval Минимальный интервал между обращениями к Redis, в секундах
     * @param LoggerInterface|null $logger
     */
    public function __construct(
        private readonly Redis                $redis,
        private readonly string               $key = 'kafka-bus:stop',
        private readonly float                $checkInterval = 5.0,
        private readonly LoggerInterface|null $logger = null,
    ) {
    }

    public function shouldStop(?Message $message = null): bool
    {
        $now = microtime(true);

        if ($now - $this->lastCheckAt < $this->checkInterval) {
            return $this->stopped;
        }

        $this->lastCheckAt = $now;

        try {
            $this->stopped = (bool) $this->redis->exists($this->key);
        }
        catch (RedisException $exception) {
            // Недоступность Redis не должна останавливать чтение: консюмер продолжает работать
            $this->logger
                ?->warning(
                    \sprintf('KafkaBus stopper check failed: %s', $exception->getMessage()),
                    ['exception' => $exception]
                );

            return false;
        }

        return $this->stopped;
    }

    public function stop(): void
    {
        $this->redis->set($this->key, '1');

        $this->stopped = true;
        $this->lastCheckAt = microtime(true);
    }

    public function resume(): void
    {
        $this->redis->del($this->key);

        $this->stopped = false;
        $this->lastCheckAt = microtime(true);
    }
}
