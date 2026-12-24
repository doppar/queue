<?php

namespace Doppar\Queue\Tests\Unit;

use Doppar\Queue\Contracts\QueueDriver;
use Doppar\Queue\Drain;
use Doppar\Queue\Drivers\MemoryDriver;
use Doppar\Queue\Exceptions\QueueException;
use Doppar\Queue\QueueManager;
use Doppar\Queue\QueueWorker;
use Doppar\Queue\Signals\FailedJobRetried;
use Doppar\Queue\Signals\JobFailed;
use Doppar\Queue\Signals\JobLeaseLost;
use Doppar\Queue\Signals\JobProcessed;
use Doppar\Queue\Signals\JobQueued;
use Doppar\Queue\Signals\JobReleased;
use Doppar\Queue\Signals\JobSignal;
use Doppar\Queue\Signals\JobStarted;
use Doppar\Queue\Signals\QueuePaused;
use Doppar\Queue\Signals\QueueResumed;
use Doppar\Queue\Signals\WorkerHeartbeat;
use Doppar\Queue\Signals\WorkerStarted;
use Doppar\Queue\Signals\WorkerStopped;
use Doppar\Queue\Support\Envelope;
use Doppar\Queue\Support\PayloadSummary;
use Doppar\Queue\Support\WorkerRecord;
use Doppar\Queue\Tests\Mock\Commands\SpyMonitorCommand;
use Doppar\Queue\Tests\Mock\Commands\SpyPauseCommand;
use Doppar\Queue\Tests\Mock\Commands\SpyRestartCommand;
use Doppar\Queue\Tests\Mock\Commands\SpyResumeCommand;
use Doppar\Queue\Tests\Mock\Jobs\FlakyJob;
use Doppar\Queue\Tests\Mock\Jobs\RecordingJob;
use Doppar\Queue\Tests\Mock\Jobs\UniqueRecordingJob;
use Doppar\Queue\Tests\Mock\MockContainer;
use Phaseolies\DI\Container;
use Phaseolies\Signals\SignalBus;
use PHPUnit\Framework\TestCase;

/**
 * What the queue tells the outside world, and how it can be controlled from there.
 */
class QueueMonitoringTest extends TestCase
{
    private const LEASE = 60;

    private int $now = 1_800_000_000;

    private QueueManager $manager;

    private QueueWorker $worker;

    private SignalBus $bus;

    /**
     * @var array<int, object>
     */
    private array $signals = [];

    private string $output = '';

    protected function setUp(): void
    {
        RecordingJob::reset();
        FlakyJob::reset();

        $this->manager = new QueueManager([
            'default' => 'memory',
            'connections' => ['memory' => ['driver' => 'memory', 'lease' => self::LEASE]],
        ], fn(): int => $this->now);

        $this->bus = new SignalBus();
        $this->bus->reportFailuresUsing(static fn() => null);

        $container = new MockContainer();
        Container::setInstance($container);
        $container->singleton(QueueManager::class, fn() => $this->manager);
        $container->alias(QueueManager::class, 'queue.worker');
        $container->singleton('signal', fn() => $this->bus);

        $this->worker = new QueueWorker($this->manager);
    }

    protected function tearDown(): void
    {
        RecordingJob::reset();
        FlakyJob::reset();
        Container::forgetInstance();
    }

    private function record(string ...$classes): void
    {
        foreach ($classes ?: [JobSignal::class] as $class) {
            $this->bus->on($class, function (object $signal): void {
                $this->signals[] = $signal;
            });
        }
    }

    /**
     * @return array<int, string>
     */
    private function names(): array
    {
        return array_map(static fn(object $signal): string => (new \ReflectionClass($signal))->getShortName(), $this->signals);
    }

    private function runOne(): bool
    {
        ob_start();

        try {
            return $this->worker->runNextJob();
        } finally {
            $this->output .= ob_get_clean();
        }
    }

    private function daemon(string $queue = 'default', array $options = []): void
    {
        ob_start();

        try {
            $this->worker->daemon($queue, $options + ['sleep' => 0, 'maxMemory' => 4096]);
        } finally {
            $this->output .= ob_get_clean();
        }
    }

    // ------------------------------------------------------------------
    // Job signals
    // ------------------------------------------------------------------

    public function testASuccessfulJobIsAnnouncedFromPushToFinish(): void
    {
        $this->record();
        $id = $this->manager->push((new RecordingJob('a'))->withPriority(7));
        $this->now += 12;
        $this->runOne();

        $this->assertSame(['JobQueued', 'JobStarted', 'JobProcessed'], $this->names());
        [$queued, $started, $processed] = $this->signals;

        foreach ($this->signals as $signal) {
            $this->assertSame($id, $signal->jobId);
            $this->assertSame(RecordingJob::class, $signal->jobClass);
            $this->assertSame('memory', $signal->connection);
            $this->assertSame('default', $signal->queue);
        }

        $this->assertSame(7, $queued->priority);
        $this->assertSame($this->now - 12, $queued->queuedAt);
        $this->assertSame(1, $started->attempt);
        $this->assertSame(12, $started->waited);
        $this->assertGreaterThanOrEqual(0.0, $processed->runtime);
    }

    public function testRetriesAreReleasedAndOnlyTheLastAttemptFails(): void
    {
        $this->record(JobReleased::class, JobFailed::class);
        $this->manager->push(new FlakyJob(failTimes: 99));

        for ($i = 0; $i < 3; $i++) {
            $this->runOne();
            $this->now += 10;
        }

        $this->assertSame(['JobReleased', 'JobReleased', 'JobFailed'], $this->names());
        $this->assertSame([1, 2, 3], array_column($this->signals, 'attempt'));
        $this->assertSame(10, $this->signals[0]->delay);
        $this->assertSame(\RuntimeException::class, $this->signals[2]->exceptionClass);
        $this->assertSame('flaky failure #3', $this->signals[2]->exception->getMessage());
        $this->assertStringContainsString('flaky failure #3', $this->manager->connection()->findFailed($this->signals[2]->failedId)->exception);
    }

    public function testAnUnreadablePayloadIsAnnouncedAsFailedWithoutAJob(): void
    {
        $this->record(JobFailed::class);
        $payload = 'a:2:{s:3:"job";O:11:"App\Gone\Jo":0:{}s:4:"data";a:2:{s:5:"jobId";s:5:"job_1";s:5:"tries";i:1;}}';
        $this->manager->connection()->push(new Envelope('x', 'default', $payload, $this->now, 0, null, $this->now));

        $this->runOne();

        $this->assertNull($this->signals[0]->job);
        $this->assertNull($this->signals[0]->runtime);
        $this->assertSame('App\Gone\Jo', $this->signals[0]->jobClass);
        $this->assertSame('job_1', $this->signals[0]->jobId);
    }

    public function testAnAttemptThatLostItsLeaseIsAnnouncedAndRunsNoFailureCallbacks(): void
    {
        $this->record(JobLeaseLost::class, JobProcessed::class, JobFailed::class);
        foreach ([false, true] as $throws) {
            RecordingJob::$during = function () use ($throws): void {
                $this->now += self::LEASE;
                $this->manager->pop();

                if ($throws) {
                    throw new \RuntimeException('late');
                }
            };

            $this->manager->push(new RecordingJob('slow'));
            $this->runOne();
            $this->manager->clear();
        }

        $this->assertSame(['JobLeaseLost', 'JobLeaseLost'], $this->names());
        $this->assertSame(0, $this->manager->connection()->countFailed());
    }

    public function testABrokenListenerNeitherBreaksJobsNorOtherListeners(): void
    {
        $this->bus->on(JobSignal::class, static fn() => throw new \Error('broken monitor'), 100);
        $this->record();

        $this->assertNotNull($this->manager->push(new RecordingJob('a')));
        $this->runOne();

        $this->assertSame(['a'], RecordingJob::$handled);
        $this->assertSame(['JobQueued', 'JobStarted', 'JobProcessed'], $this->names());
        $this->assertSame(0, $this->manager->connection()->countFailed());
    }

    public function testBulkPushesAnnounceOnlyTheJobsThatWereStored(): void
    {
        $this->record(JobQueued::class);

        $stored = $this->manager->pushMany([
            new RecordingJob('a'),
            new UniqueRecordingJob('u'),
            new UniqueRecordingJob('u'),
            new RecordingJob('b'),
        ]);

        $this->assertSame(3, $stored);
        $this->assertSame(['a', 'u', 'b'], array_map(fn($signal) => $signal->job->label, $this->signals));

        while ($this->runOne()) {
        }

        $this->assertSame(['a', 'u', 'b'], RecordingJob::$handled);
    }

    public function testARefusedUniqueJobIsNotAnnounced(): void
    {
        $this->record(JobQueued::class);
        $this->manager->push(new UniqueRecordingJob('u'));
        $this->manager->push(new UniqueRecordingJob('u'));

        $this->assertCount(1, $this->signals);
    }

    public function testRetryingAFailedJobLinksTheOldJobToTheNewOne(): void
    {
        $this->record(JobQueued::class, FailedJobRetried::class);
        $old = $this->manager->push(new RecordingJob('a'));
        $failedId = $this->manager->markAsFailed($this->manager->pop(), new \RuntimeException('x'));
        $this->signals = [];

        $this->assertTrue($this->manager->retryFailed($failedId));
        $this->assertFalse($this->manager->retryFailed($failedId), 'a second click does nothing');

        $this->assertSame(['JobQueued', 'FailedJobRetried'], $this->names());
        $this->assertSame($failedId, $this->signals[1]->failedId);
        $this->assertSame($old, $this->signals[1]->previousJobId);
        $this->assertSame($this->signals[0]->jobId, $this->signals[1]->jobId);
        $this->assertNotSame($old, $this->signals[1]->jobId);
        $this->assertSame(1, $this->manager->size());
    }

    public function testAStaleRecordCannotBeRetriedAgain(): void
    {
        $this->manager->push(new RecordingJob('a'));
        $this->manager->markAsFailed($this->manager->pop(), new \RuntimeException('x'));
        $record = $this->manager->failedPage()[0];

        $this->assertTrue($this->manager->retryFailed($record));
        $this->assertFalse($this->manager->retryFailed($record));
        $this->assertSame(1, $this->manager->size());
    }

    // ------------------------------------------------------------------
    // Chains
    // ------------------------------------------------------------------

    public function testTheChainFailureCallbackWaitsForTheLastAttempt(): void
    {
        $flaky = new FlakyJob(failTimes: 1);

        Drain::conduct([$flaky, new RecordingJob('after')])
            ->catch(static function (): void {
                RecordingJob::$handled[] = 'chain-failed';
            })
            ->dispatch();

        for ($i = 0; $i < 3; $i++) {
            $this->runOne();
            $this->now += 10;
        }

        $this->assertSame(['after'], RecordingJob::$handled);
    }

    public function testABrokenChainFailureCallbackDoesNotKeepTheJobQueued(): void
    {
        $flaky = new FlakyJob(failTimes: 99);
        $flaky->tries = 1;

        Drain::conduct([$flaky])->catch(static fn() => throw new \RuntimeException('callback broke'))->dispatch();
        $this->runOne();

        $this->assertSame(1, $this->manager->connection()->countFailed());
        $this->assertSame(['flaky failure #1'], FlakyJob::$failedWith, 'failed() still runs');
        $this->assertStringContainsString('callback broke', $this->output);
    }

    // ------------------------------------------------------------------
    // Workers
    // ------------------------------------------------------------------

    public function testADaemonIsListedWhileItRunsAndRemovedWhenItStops(): void
    {
        $seen = null;
        RecordingJob::$during = function () use (&$seen): void {
            $seen = $this->manager->workers();
        };
        $this->record(WorkerStarted::class, WorkerStopped::class);

        $id = $this->manager->push(new RecordingJob('a'));
        $this->daemon('high, default', ['maxJobs' => 1]);

        $this->assertCount(1, $seen);
        $this->assertSame(WorkerRecord::BUSY, $seen[0]->state);
        $this->assertSame(['high', 'default'], $seen[0]->queues);
        $this->assertSame(RecordingJob::class, $seen[0]->jobClass);
        $this->assertSame($id, $seen[0]->jobId);
        $this->assertSame(getmypid(), $seen[0]->pid);
        $this->assertSame([], $this->manager->workers());
        $this->assertSame(['WorkerStarted', 'WorkerStopped'], $this->names());
        $this->assertSame(1, $this->signals[1]->worker->processed);
        $this->assertStringContainsString('Maximum job limit', $this->signals[1]->reason);
    }

    public function testAWorkerThatStopsReportingIsLostOrStalled(): void
    {
        $record = fn(string $state): WorkerRecord => new WorkerRecord('w', 'c', ['q'], 'h', 1, $state, 0, 100, 115);

        $this->assertSame('idle', $record(WorkerRecord::IDLE)->status(115));
        $this->assertSame('lost', $record(WorkerRecord::IDLE)->status(116));
        $this->assertSame('stalled', $record(WorkerRecord::BUSY)->status(116));
        $this->assertNull(WorkerRecord::fromJson('{"id":"w"}'));
        $this->assertNull(WorkerRecord::fromJson('broken'));
    }

    public function testAPausedQueueIsSkippedWhileOthersKeepRunning(): void
    {
        $this->manager->push((new RecordingJob('held'))->onQueue('emails'));
        $this->manager->push(new RecordingJob('runs'));
        $this->manager->pause('emails');

        $this->daemon('emails,default', ['maxJobs' => 1]);

        $this->assertSame(['runs'], RecordingJob::$handled);
        $this->assertSame(1, $this->manager->size('emails'));
    }

    public function testAWorkerWithOnlyPausedQueuesWaitsAndSaysSo(): void
    {
        $this->manager->push(new RecordingJob('held'));
        $this->manager->pause();
        $state = null;

        $this->bus->on(WorkerHeartbeat::class, function () use (&$state): void {
            $state = $this->manager->workers()[0]->state;
            $this->worker->stop();
        });

        $this->daemon();

        $this->assertSame(WorkerRecord::PAUSED, $state);
        $this->assertSame([], RecordingJob::$handled);
    }

    public function testARestartRequestStopsAWorkerAfterItsCurrentJobButNotANewOne(): void
    {
        $this->manager->restartWorkers();
        $this->record(WorkerStopped::class);

        RecordingJob::$during = function (): void {
            $this->manager->restartWorkers();
            (new \ReflectionProperty(QueueWorker::class, 'nextReportAt'))->setValue($this->worker, 0);
        };

        $this->manager->push(new RecordingJob('first'));
        $this->manager->push(new RecordingJob('second'));
        $this->daemon();

        $this->assertSame(['first'], RecordingJob::$handled, 'the earlier request was ignored, the new one was followed');
        $this->assertSame('Restart requested', $this->signals[0]->reason);
        $this->assertSame(1, $this->manager->size());
    }

    public function testAWorkerKeepsRunningJobsWhenMonitoringStorageFails(): void
    {
        $this->manager->extend('memory', fn(array $config, \Closure $clock) => new class($config, $clock) extends MemoryDriver {
            public function pausedQueues(): array
            {
                throw new \RuntimeException('no table');
            }
        });

        $this->manager->push(new RecordingJob('a'));
        $this->manager->push(new RecordingJob('b'));
        $this->daemon(options: ['maxJobs' => 2]);

        $this->assertSame(['a', 'b'], RecordingJob::$handled);
        $this->assertSame(1, substr_count($this->output, 'Queue monitoring is unavailable: no table'), 'reported once, not per job');
    }

    public function testADriverWithoutMonitoringStillRunsJobsAndExplainsItself(): void
    {
        $this->manager->extend('memory', fn(array $config, \Closure $clock) => $this->plainDriver(new MemoryDriver($config, $clock)));

        $this->manager->push(new RecordingJob('a'));
        $this->daemon(options: ['maxJobs' => 1]);
        $this->assertSame(['a'], RecordingJob::$handled);

        $this->manager->push(new RecordingJob('b'));
        $this->assertTrue($this->manager->markAsFailed($this->manager->pop(), new \RuntimeException('x')));
        $this->assertCount(1, iterator_to_array($this->manager->eachFailed(), false));
        $this->assertTrue($this->manager->retryFailed(1));
        $this->assertFalse($this->manager->isMonitorable());

        $this->expectException(QueueException::class);
        $this->manager->pause();
    }

    /**
     * Hide everything but the original contract of a driver.
     */
    private function plainDriver(MemoryDriver $inner): QueueDriver
    {
        $methods = '';

        foreach ((new \ReflectionClass(QueueDriver::class))->getMethods() as $method) {
            $parameters = [];

            foreach ($method->getParameters() as $parameter) {
                $default = $parameter->isOptional() ? ' = ' . var_export($parameter->getDefaultValue(), true) : '';
                $type = preg_replace('/(Doppar[\w\\\\]+)/', '\\\\$1', (string) $parameter->getType());
                $parameters[] = "{$type} \${$parameter->getName()}{$default}";
            }

            $return = preg_replace('/(Doppar[\w\\\\]+)/', '\\\\$1', (string) $method->getReturnType());
            $methods .= "public function {$method->getName()}(" . implode(', ', $parameters)
                . "): {$return} { return \$this->inner->{$method->getName()}(...func_get_args()); }\n";
        }

        return eval("return new class(\$inner) implements \\Doppar\\Queue\\Contracts\\QueueDriver {
            public function __construct(private \$inner) {}
            {$methods}
        };");
    }

    // ------------------------------------------------------------------
    // Reading
    // ------------------------------------------------------------------

    public function testAPayloadIsDescribedWithoutRunningAnyOfItsCode(): void
    {
        $id = $this->manager->push(new RecordingJob('a s:4:"data";a:1:{x}'));
        $summary = PayloadSummary::from($this->manager->pop()->payload);

        $this->assertSame(RecordingJob::class, $summary->jobClass);
        $this->assertSame($id, $summary->jobId);
        $this->assertSame(1, $summary->tries);

        $this->assertNull(PayloadSummary::from('garbage')->jobClass);
        $this->assertNull(PayloadSummary::from('a:1:{s:3:"job";i:5;}')->jobId);
    }

    public function testEachFailedWalksMoreThanOnePage(): void
    {
        for ($i = 0; $i < 230; $i++) {
            $this->manager->push(new RecordingJob("j{$i}"));
            $this->manager->markAsFailed($this->manager->pop(), new \RuntimeException('x'));
        }

        $this->assertCount(230, array_unique(array_column(iterator_to_array($this->manager->eachFailed(), false), 'id')));
        $this->assertCount(0, iterator_to_array($this->manager->eachFailed('other'), false));
    }

    public function testWaitTimeIsTheAgeOfTheJobAtTheFront(): void
    {
        $this->assertNull($this->manager->waitTime());
        $this->manager->push(new RecordingJob());
        $this->now += 33;
        $this->assertSame(33, $this->manager->waitTime());
    }

    // ------------------------------------------------------------------
    // Commands
    // ------------------------------------------------------------------

    public function testQueuesArePausedResumedAndRestartedFromTheConsole(): void
    {
        $this->record(QueuePaused::class, QueueResumed::class);

        $this->assertSame(0, (new SpyPauseCommand())->withOptions(['queue' => 'emails'])->handle());
        $this->assertSame(['emails'], $this->manager->pausedQueues());

        $monitor = (new SpyMonitorCommand())->withOptions([]);
        $monitor->handle();
        $this->assertSame([['emails', 0, 0, 0, 'paused']], $monitor->tables[0]->rows, 'an empty paused queue is still shown');

        $this->assertSame(0, (new SpyResumeCommand())->withOptions(['queue' => 'emails'])->handle());
        $this->assertSame([], $this->manager->pausedQueues());

        $again = (new SpyResumeCommand())->withOptions(['queue' => 'emails']);
        $again->handle();
        $this->assertStringContainsString('was not paused', $again->lines[0]);
        $this->assertSame(['QueuePaused', 'QueueResumed'], $this->names());

        $this->assertSame(0, (new SpyRestartCommand())->withOptions([])->handle());
        $this->assertSame(1, $this->manager->connection()->restartToken());

        $unknown = (new SpyPauseCommand())->withOptions(['connection' => 'nope']);
        $this->assertSame(1, $unknown->handle());
        $this->assertStringContainsString('not configured', $unknown->errors[0]);
    }
}
