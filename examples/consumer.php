<?php


use KafkaBus\Core\BusInterface;
use KafkaBus\Core\Consumers\Stoppers\NullStopper;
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

// SIGINT/SIGTERM: воркер остановится после обработки и коммита текущего сообщения
$stopper = \function_exists('pcntl_signal')
    ? new SignalStopper()
    : new NullStopper();

$runner = (new WorkerRunnerFactory($workerRegistry, new ConsumerStreamFactory($stopper)))
    ->create($bus, 'products-worker');

$runner->run();
