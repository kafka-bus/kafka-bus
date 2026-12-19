<?php

declare(strict_types=1);

namespace KafkaBus\Core\Tests;

use KafkaBus\Core\Consumers\Stoppers\RedisStopper;
use Redis;
use RedisException;
use Testo\Assert;
use Testo\Core\Exception\SkipTest;
use Testo\Test;

#[Test]
final class RedisStopperTest
{
    public function stopsAndResumesAllConsumersViaSharedKey(): void
    {
        $redis = $this->connect();
        $key = 'kafka-bus:test:stop:' . bin2hex(random_bytes(4));

        $consumerStopper = new RedisStopper($redis, $key, checkInterval: 0.0);
        $anotherConsumerStopper = new RedisStopper($redis, $key, checkInterval: 0.0);

        try {
            Assert::false($consumerStopper->shouldStop());

            $consumerStopper->stop();

            Assert::true($anotherConsumerStopper->shouldStop());

            $consumerStopper->resume();

            Assert::false($anotherConsumerStopper->shouldStop());
        }
        finally {
            $redis->del($key);
        }
    }

    public function throttlesRedisChecks(): void
    {
        $redis = $this->connect();
        $key = 'kafka-bus:test:stop:' . bin2hex(random_bytes(4));

        $stopper = new RedisStopper($redis, $key, checkInterval: 0.05);

        try {
            Assert::false($stopper->shouldStop());

            $redis->set($key, '1');

            Assert::false($stopper->shouldStop());

            usleep(60_000);

            Assert::true($stopper->shouldStop());
        }
        finally {
            $redis->del($key);
        }
    }

    public function failsOpenWhenRedisIsUnavailable(): void
    {
        if (! \extension_loaded('redis')) {
            throw new SkipTest('ext-redis is not installed');
        }

        $stopper = new RedisStopper(new Redis(), checkInterval: 0.0);

        Assert::false($stopper->shouldStop());
    }

    private function connect(): Redis
    {
        if (! \extension_loaded('redis')) {
            throw new SkipTest('ext-redis is not installed');
        }

        $redis = new Redis();

        try {
            $redis->connect('127.0.0.1', 6379, 1.0);
        }
        catch (RedisException $exception) {
            throw new SkipTest('Redis server is not available: ' . $exception->getMessage());
        }

        return $redis;
    }
}
