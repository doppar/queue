<?php

/**
 * Child process used by JobProcessTest: runs one job with a timeout through the
 * real worker against Redis. The outcome is read from Redis by the test.
 *
 * Usage: php process_job_worker.php <base64 json spec>
 */

error_reporting(E_ALL & ~E_DEPRECATED);
ini_set('display_errors', '0');

require __DIR__ . '/../../vendor/autoload.php';

use Doppar\Queue\QueueManager;
use Doppar\Queue\QueueWorker;
use Doppar\Queue\Signals\WorkerHeartbeat;
use Doppar\Queue\Tests\Mock\MockContainer;
use Phaseolies\Database\Database;
use Phaseolies\DI\Container;
use Phaseolies\Signals\SignalBus;

$spec = json_decode(base64_decode($argv[1]), true, flags: JSON_THROW_ON_ERROR);

$manager = new QueueManager([
    'default' => 'redis',
    'connections' => ['redis' => [
        'driver' => 'redis',
        'connection' => $spec['url'],
        'options' => ['parameters' => ['database' => $spec['db']]],
        'prefix' => $spec['prefix'],
    ]],
]);

$bus = new SignalBus();
$bus->on(WorkerHeartbeat::class, function (WorkerHeartbeat $signal): void {
    echo 'heartbeat ', $signal->worker->state, "\n";
});

$container = new MockContainer();
Container::setInstance($container);
$container->bind('db', fn() => new Database('default'));
$container->singleton(QueueManager::class, fn() => $manager);
$container->alias(QueueManager::class, 'queue.worker');
$container->singleton('signal', fn() => $bus);

$worker = new QueueWorker($manager);
$worker->setReportInterval(1);
$worker->daemon('default', ['maxJobs' => 1, 'sleep' => 0, 'maxMemory' => 1024]);
