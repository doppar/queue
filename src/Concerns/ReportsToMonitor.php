<?php

namespace Doppar\Queue\Concerns;

use Doppar\Queue\Contracts\JobInterface;
use Doppar\Queue\Contracts\MonitorableDriver;
use Doppar\Queue\Signals\WorkerHeartbeat;
use Doppar\Queue\Signals\WorkerStarted;
use Doppar\Queue\Signals\WorkerStopped;
use Doppar\Queue\Support\ReservedJob;
use Doppar\Queue\Support\WorkerRecord;

trait ReportsToMonitor
{
    /**
     * Seconds to wait before using the monitoring storage again after an error
     *
     * @var int
     */
    protected int $monitorRetryAfter = 60;

    /**
     * Seconds after which a worker that stopped reporting is removed
     *
     * @var int
     */
    protected int $workerRetention = 86400;

    /**
     * Seconds between two reports.
     *
     * @var int
     */
    protected int $reportEvery = 5;

    /**
     * @var string|null
     */
    protected ?string $workerId = null;

    /**
     * @var array<int, string>
     */
    protected array $workerQueues = [];

    /**
     * @var array<int, string>
     */
    protected array $pausedQueues = [];

    /**
     * @var int
     */
    protected int $workerStartedAt = 0;

    /**
     * @var int
     */
    protected int $nextReportAt = 0;

    /**
     * @var int
     */
    protected int $monitorDownUntil = 0;

    /**
     * @var int|null
     */
    protected ?int $restartToken = null;

    /**
     * @var bool
     */
    protected bool $restartRequested = false;

    /**
     * @var string
     */
    protected string $stopReason = '';

    /**
     * @var int
     */
    protected int $jobsFailed = 0;

    /**
     * @var array{class: string, id: string|null, queue: string, startedAt: int, leaseExpiresAt: int}|null
     */
    protected ?array $reportedJob = null;

    /**
     * Set how often, in seconds, the worker reports its state and checks for requests.
     *
     * @param int $seconds
     * @return void
     */
    public function setReportInterval(int $seconds): void
    {
        $this->reportEvery = max(1, $seconds);
    }

    /**
     * Begin reporting as a worker of the given queues.
     *
     * @param string $queue
     * @return void
     */
    protected function startReporting(string $queue): void
    {
        $this->workerId = sprintf('%s:%d:%s', substr((string) gethostname(), 0, 60), getmypid(), bin2hex(random_bytes(4)));
        $this->workerQueues = array_values(array_unique(array_filter(array_map('trim', explode(',', $queue)), static fn(string $name): bool => $name !== '')));
        $this->workerStartedAt = $this->manager->now();
        $this->nextReportAt = 0;

        $this->withMonitor(fn(MonitorableDriver $driver) => $driver->pruneWorkers($this->manager->now() - $this->workerRetention));
        $this->emit(WorkerStarted::class, fn() => new WorkerStarted($this->workerRecord()));
    }

    /**
     * Remove this worker from the registry.
     *
     * @return void
     */
    protected function stopReporting(): void
    {
        if ($this->workerId === null) {
            return;
        }

        $id = $this->workerId;
        $this->reportedJob = null;

        $this->withMonitor(fn(MonitorableDriver $driver) => $driver->forgetWorker($id));
        $this->emit(WorkerStopped::class, fn() => new WorkerStopped($this->workerRecord(), $this->stopReason));

        $this->workerId = null;
    }

    /**
     * Publish the state of the worker and read pending requests, when it is time to.
     *
     * @return void
     */
    protected function report(): void
    {
        if ($this->workerId === null || time() < $this->nextReportAt) {
            return;
        }

        $this->nextReportAt = time() + $this->reportEvery;

        if ($this->reservation === null) {
            $this->reportedJob = null;
        }

        $this->withMonitor(function (MonitorableDriver $driver): void {
            $this->pausedQueues = $driver->pausedQueues();

            $token = $driver->restartToken();
            $this->restartToken ??= $token;
            $this->restartRequested = $token !== $this->restartToken;

            $driver->saveWorker($this->workerRecord());
        });

        $this->emit(WorkerHeartbeat::class, fn() => new WorkerHeartbeat($this->workerRecord()));
    }

    /**
     * Publish the job the worker is about to run.
     *
     * @param JobInterface $job
     * @param ReservedJob $queueJob
     * @return void
     */
    protected function reportJob(JobInterface $job, ReservedJob $queueJob): void
    {
        if ($this->workerId === null) {
            return;
        }

        $this->reportedJob = [
            'class' => $job::class,
            'id' => $job->getJobId(),
            'queue' => $queueJob->queue,
            'startedAt' => $queueJob->reservedAt,
            'leaseExpiresAt' => $queueJob->leaseExpiresAt,
        ];

        $this->withMonitor(fn(MonitorableDriver $driver) => $driver->saveWorker($this->workerRecord()));
    }

    /**
     * Publish that the worker ran out of work, unless that is already known.
     *
     * @return void
     */
    protected function reportIdle(): void
    {
        if ($this->workerId === null || $this->reportedJob === null) {
            return;
        }

        $this->reportedJob = null;

        $this->withMonitor(fn(MonitorableDriver $driver) => $driver->saveWorker($this->workerRecord()));
    }

    /**
     * Determine if a restart was requested since the worker started.
     *
     * @return bool
     */
    protected function restartRequested(): bool
    {
        return $this->restartRequested;
    }

    /**
     * Get the queues of this worker that are not paused.
     *
     * @return array<int, string>
     */
    protected function openQueues(): array
    {
        return array_values(array_diff($this->workerQueues, $this->pausedQueues));
    }

    /**
     * Describe the worker as it is now.
     *
     * @return WorkerRecord
     */
    protected function workerRecord(): WorkerRecord
    {
        $now = $this->manager->now();
        $job = $this->reportedJob;
        $expectedBy = $now + 3 * max($this->reportEvery, $this->sleep);

        return new WorkerRecord(
            (string) $this->workerId,
            $this->connectionName(),
            $this->workerQueues,
            (string) gethostname(),
            (int) getmypid(),
            match (true) {
                $job !== null => WorkerRecord::BUSY,
                $this->openQueues() === [] => WorkerRecord::PAUSED,
                default => WorkerRecord::IDLE,
            },
            $this->workerStartedAt,
            $now,
            $job === null ? $expectedBy : max($expectedBy, $job['leaseExpiresAt']),
            $this->jobsProcessed,
            $this->jobsFailed,
            memory_get_usage(true),
            $job['class'] ?? null,
            $job['id'] ?? null,
            $job['queue'] ?? null,
            $job['startedAt'] ?? null
        );
    }

    /**
     * Use the monitoring storage, leaving it alone for a while after an error.
     *
     * @param \Closure(MonitorableDriver): mixed $callback
     * @return void
     */
    protected function withMonitor(\Closure $callback): void
    {
        if (time() < $this->monitorDownUntil) {
            return;
        }

        try {
            $driver = $this->manager->connection($this->connection);

            if ($driver instanceof MonitorableDriver) {
                $callback($driver);
            }
        } catch (\Throwable $e) {
            $this->monitorDownUntil = time() + $this->monitorRetryAfter;
            $this->logError('Queue monitoring is unavailable: ' . $e->getMessage());
        }
    }
}
