<?php

use KafkaBus\Core\BusInterface;
use KafkaBus\Core\Consumers\Stoppers\ChainStopper;
use KafkaBus\Core\Consumers\Stoppers\RedisStopper;
use KafkaBus\Core\Consumers\Stoppers\SignalStopper;
use KafkaBus\Core\Topics\TopicRegistry;
use KafkaBus\Worker\Consumers\ConsumerStreamFactory;
use KafkaBus\Worker\Options as WorkerOptions;
use KafkaBus\Worker\Registry\MemoryWorkerRegistry;
use KafkaBus\Worker\Worker;
use KafkaBus\Worker\WorkerRunnerFactory;

require '../vendor/autoload.php';

/** @var BusInterface $bus */
/** @var TopicRegistry $topicRegistry */
require 'bus.php';

$redis = new Redis();
$redis->connect('127.0.0.1', 6379);

$stoppers = [
    // Периодический режим: все консюмеры проверяют общий ключ раз в несколько секунд.
    // Остановить все: redis-cli SET kafka-bus:stop 1 (или $redisStopper->stop()).
    // Возобновить:   redis-cli DEL kafka-bus:stop (или $redisStopper->resume()).
    new RedisStopper($redis, checkInterval: 5.0),
];

// Drain-режим для деплоя: SIGTERM (Kubernetes) останавливает воркер
// после обработки и коммита текущего сообщения.
if (\function_exists('pcntl_signal')) {
    $stoppers[] = new SignalStopper([SIGTERM]);
}

$workerRegistry = MemoryWorkerRegistry::make()
    ->add(new Worker(
        name: 'products-worker',
        topics: [$topicRegistry->get('products')],
        options: new WorkerOptions(
            additionalOptions: [
                'group.id' => 'products-microservice',
                'auto.offset.reset' => 'earliest',
            ],
        ),
    ));

(new WorkerRunnerFactory($workerRegistry, new ConsumerStreamFactory(new ChainStopper($stoppers))))
    ->create($bus, 'products-worker')
    ->run();
