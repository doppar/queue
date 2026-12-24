<?php

namespace Doppar\Queue;

use Closure;
use Doppar\Queue\Concerns\EmitsSignals;
use Doppar\Queue\Contracts\JobInterface;
use Doppar\Queue\Contracts\MonitorableDriver;
use Doppar\Queue\Contracts\QueueDriver;
use Doppar\Queue\Drivers\DatabaseDriver;
use Doppar\Queue\Drivers\MemoryDriver;
use Doppar\Queue\Drivers\RedisDriver;
use Doppar\Queue\Exceptions\JobProcessException;
use Doppar\Queue\Exceptions\QueueException;
use Doppar\Queue\Signals\FailedJobRetried;
use Doppar\Queue\Signals\JobQueued;
use Doppar\Queue\Signals\QueuePaused;
use Doppar\Queue\Signals\QueueResumed;
use Doppar\Queue\Support\Envelope;
use Doppar\Queue\Support\FailedJobRecord;
use Doppar\Queue\Support\ReservedJob;
use Doppar\Queue\Support\WorkerRecord;

class QueueManager
{
    use EmitsSignals;

    /**
     * Failed jobs read at a time by eachFailed()
     */
    private const FAILED_PAGE = 100;

    /**
     * The default queue name.
     *
     * @var string
     */
    protected $defaultQueue = 'default';

    /**
     * @var array<string, mixed>|null
     */
    protected ?array $config;

    /**
     * @var Closure(): int
     */
    protected Closure $clock;

    /**
     * Resolved connections
     *
     * @var array<string, QueueDriver>
     */
    protected array $connections = [];

    /**
     * Custom driver factories registered with extend()
     *
     * @var array<string, Closure(array<string, mixed>, Closure): QueueDriver>
     */
    protected array $customDrivers = [];

    /**
     * @param array<string, mixed>|null $config
     * @param (Closure(): int)|null $clock
     */
    public function __construct(?array $config = null, ?Closure $clock = null)
    {
        $this->config = $config;
        $this->clock = $clock ?? static fn(): int => time();
    }

    /**
     * Get a queue driver by connection name, or the default connection.
     *
     * @param string|null $name
     * @return QueueDriver
     * @throws QueueException
     */
    public function connection(?string $name = null): QueueDriver
    {
        $name ??= $this->getDefaultConnection();

        return $this->connections[$name] ??= $this->makeDriver($name);
    }

    /**
     * Get the default connection name.
     *
     * @return string
     */
    public function getDefaultConnection(): string
    {
        return (string) ($this->config()['default'] ?? 'database');
    }

    /**
     * Register a factory for a custom driver name
     *
     * @param string $driver
     * @param Closure(array<string, mixed>, Closure): QueueDriver $factory
     * @return void
     */
    public function extend(string $driver, Closure $factory): void
    {
        $this->customDrivers[$driver] = $factory;
        $this->connections = [];
    }

    /**
     * Drop a resolved connection (or all of them) so it is rebuilt on next use.
     *
     * @param string|null $name
     * @return void
     */
    public function purge(?string $name = null): void
    {
        if ($name === null) {
            $this->connections = [];

            return;
        }

        unset($this->connections[$name]);
    }

    /**
     * Push a job onto the queue.
     *
     * @param JobInterface $job
     * @param string|null $connection
     * @return string|null Job ID, or null when refused as a duplicate of a unique job
     * @throws QueueException
     */
    public function push(JobInterface $job, ?string $connection = null): ?string
    {
        try {
            $envelope = $this->envelopeFor($job);
            $name = $this->connectionFor($job, $connection) ?? $this->getDefaultConnection();
            $stored = $this->connection($name)->push($envelope);
        } catch (\Throwable $e) {
            throw new QueueException("Failed to push job to queue: " . $e->getMessage(), 0, $e);
        }

        if (!$stored) {
            return null;
        }

        $this->announceQueued($job, $envelope, $name);

        return $envelope->id;
    }

    /**
     * Push many jobs with as few round trips as the driver allows.
     *
     * @param array<int, JobInterface> $jobs
     * @param string|null $connection
     * @return int
     * @throws QueueException
     */
    public function pushMany(array $jobs, ?string $connection = null): int
    {
        try {
            $grouped = [];

            foreach ($jobs as $job) {
                $grouped[$this->connectionFor($job, $connection) ?? $this->getDefaultConnection()][] = [$job, $this->envelopeFor($job)];
            }

            $stored = 0;

            foreach ($grouped as $name => $entries) {
                $stored += $this->storeMany((string) $name, $entries);
            }

            return $stored;
        } catch (\Throwable $e) {
            throw new QueueException("Failed to push jobs to queue: " . $e->getMessage(), 0, $e);
        }
    }

    /**
     * Claim the next job. Accepts a queue name, a comma separated list, or an
     * array; queues are tried in the order given.
     *
     * @param string|array<int, string> $queue
     * @param string|null $connection
     * @return ReservedJob|null
     */
    public function pop(string|array $queue = 'default', ?string $connection = null): ?ReservedJob
    {
        return $this->connection($connection)->pop($queue);
    }

    /**
     * Delete a job from the queue.
     *
     * @param ReservedJob $queueJob
     * @param string|null $connection
     * @return bool
     */
    public function delete(ReservedJob $queueJob, ?string $connection = null): bool
    {
        return $this->connection($connection)->delete($queueJob);
    }

    /**
     * Release a job back to the queue.
     *
     * @param ReservedJob $queueJob
     * @param int $delay
     * @param string|null $connection
     * @return bool
     */
    public function release(ReservedJob $queueJob, int $delay = 0, ?string $connection = null): bool
    {
        return $this->connection($connection)->release($queueJob, $delay);
    }

    /**
     * Extend the lease of a job that is still being worked on.
     *
     * @param ReservedJob $queueJob
     * @param int $seconds
     * @param string|null $connection
     * @return bool
     */
    public function extendLease(ReservedJob $queueJob, int $seconds, ?string $connection = null): bool
    {
        return $this->connection($connection)->extend($queueJob, $seconds);
    }

    /**
     * Move a job to the failed store.
     *
     * @param ReservedJob $queueJob
     * @param \Throwable $exception
     * @param string|null $connection
     * @return string|int|bool
     */
    public function markAsFailed(ReservedJob $queueJob, \Throwable $exception, ?string $connection = null): string|int|bool
    {
        $driver = $this->connection($connection);
        $text = $this->formatException($exception);

        return $driver instanceof MonitorableDriver
            ? $driver->moveToFailed($queueJob, $text) ?? false
            : $driver->fail($queueJob, $text);
    }

    /**
     * Get the count of jobs in a queue that are not reserved.
     *
     * @param string $queue
     * @param string|null $connection
     * @return int
     */
    public function size(string $queue = 'default', ?string $connection = null): int
    {
        return $this->connection($connection)->size($queue);
    }

    /**
     * Break a queue down into ready, delayed and reserved jobs.
     *
     * @param string $queue
     * @param string|null $connection
     * @return array{ready: int, delayed: int, reserved: int}
     */
    public function stats(string $queue = 'default', ?string $connection = null): array
    {
        return $this->connection($connection)->stats($queue);
    }

    /**
     * Clear all jobs from a queue.
     *
     * @param string $queue
     * @param string|null $connection
     * @return int Number of jobs deleted
     */
    public function clear(string $queue = 'default', ?string $connection = null): int
    {
        return $this->connection($connection)->clear($queue);
    }

    /**
     * Put a failed job back on its queue and remove it from the failed store.
     *
     * @param FailedJobRecord|string|int $failed
     * @param string|null $connection
     * @return bool
     */
    public function retryFailed(FailedJobRecord|string|int $failed, ?string $connection = null): bool
    {
        $driver = $this->connection($connection);
        $record = $failed instanceof FailedJobRecord ? $failed : $driver->findFailed($failed);

        if ($record === null) {
            return false;
        }

        $job = $this->unserializeJob($record->payload);

        if ($job instanceof Job) {
            $job->attempts = 0;
        }

        $previousJobId = $job->getJobId();
        $name = $connection ?? $this->getDefaultConnection();

        if (!$this->requeue($driver, $record, $job, $name)) {
            return false;
        }

        $this->emitAfterCommit(
            FailedJobRetried::class,
            fn() => new FailedJobRetried($name, $job->queue(), $job->getJobId(), $job::class, $record->id, $previousJobId),
            $this->databaseOf($name)
        );

        return true;
    }

    /**
     * Get one page of failed jobs, newest first.
     *
     * @param int $limit
     * @param string|null $after
     * @param string|null $queue
     * @param string|null $connection
     * @return array<int, FailedJobRecord>
     */
    public function failedPage(int $limit = 50, ?string $after = null, ?string $queue = null, ?string $connection = null): array
    {
        return $this->monitorable($connection)->failedPage($limit, $after, $queue);
    }

    /**
     * Walk through every failed job, newest first, without loading them all at once.
     *
     * @param string|null $queue
     * @param string|null $connection
     * @return \Generator<int, FailedJobRecord>
     */
    public function eachFailed(?string $queue = null, ?string $connection = null): \Generator
    {
        $driver = $this->connection($connection);

        if (!$driver instanceof MonitorableDriver) {
            foreach ($driver->failedJobs() as $record) {
                if ($queue === null || $record->queue === $queue) {
                    yield $record;
                }
            }

            return;
        }

        $cursor = null;

        while (($page = $driver->failedPage(self::FAILED_PAGE, $cursor, $queue)) !== []) {
            $cursor = $page[array_key_last($page)]->cursor();

            foreach ($page as $record) {
                yield $record;
            }
        }
    }

    /**
     * Get how many seconds the job at the front of a queue has been ready to run.
     *
     * @param string $queue
     * @param string|null $connection
     * @return int|null
     */
    public function waitTime(string $queue = 'default', ?string $connection = null): ?int
    {
        $oldest = $this->monitorable($connection)->oldestReadyAt($queue);

        return $oldest === null ? null : max(0, $this->now() - $oldest);
    }

    /**
     * Stop daemon workers from taking jobs of a queue. Jobs can still be pushed to it.
     *
     * @param string $queue
     * @param string|null $connection
     * @return void
     */
    public function pause(string $queue = 'default', ?string $connection = null): void
    {
        $this->monitorable($connection)->pauseQueue($queue);

        $name = $connection ?? $this->getDefaultConnection();
        $this->emit(QueuePaused::class, fn() => new QueuePaused($name, $queue));
    }

    /**
     * Let daemon workers take jobs of a paused queue again.
     *
     * @param string $queue
     * @param string|null $connection
     * @return bool
     */
    public function resume(string $queue = 'default', ?string $connection = null): bool
    {
        if (!$this->monitorable($connection)->resumeQueue($queue)) {
            return false;
        }

        $name = $connection ?? $this->getDefaultConnection();
        $this->emit(QueueResumed::class, fn() => new QueueResumed($name, $queue));

        return true;
    }

    /**
     * Get the names of the paused queues.
     *
     * @param string|null $connection
     * @return array<int, string>
     */
    public function pausedQueues(?string $connection = null): array
    {
        return $this->monitorable($connection)->pausedQueues();
    }

    /**
     * Ask every daemon worker of a connection to stop after its current job.
     *
     * @param string|null $connection
     * @return void
     */
    public function restartWorkers(?string $connection = null): void
    {
        $this->monitorable($connection)->requestRestart();
    }

    /**
     * Get the daemon workers of a connection.
     *
     * @param string|null $connection
     * @return array<int, WorkerRecord>
     */
    public function workers(?string $connection = null): array
    {
        return $this->monitorable($connection)->workers();
    }

    /**
     * Determine if a connection can be monitored and controlled.
     *
     * @param string|null $connection
     * @return bool
     */
    public function isMonitorable(?string $connection = null): bool
    {
        return $this->connection($connection) instanceof MonitorableDriver;
    }

    /**
     * Get the current unix time of the queue.
     *
     * @return int
     */
    public function now(): int
    {
        return ($this->clock)();
    }

    /**
     * Get a connection that can be monitored.
     *
     * @param string|null $connection
     * @return MonitorableDriver
     * @throws QueueException
     */
    protected function monitorable(?string $connection): MonitorableDriver
    {
        $driver = $this->connection($connection);

        if (!$driver instanceof MonitorableDriver) {
            $name = $connection ?? $this->getDefaultConnection();

            throw new QueueException("Queue connection [{$name}] uses a driver that cannot be monitored.");
        }

        return $driver;
    }

    /**
     * Put a failed job back on its queue, in one atomic step when the driver can.
     *
     * @param QueueDriver $driver
     * @param FailedJobRecord $record
     * @param JobInterface $job
     * @param string $name
     * @return bool
     */
    protected function requeue(QueueDriver $driver, FailedJobRecord $record, JobInterface $job, string $name): bool
    {
        $target = $this->connectionFor($job, $name) ?? $name;

        if (!$driver instanceof MonitorableDriver || $this->connection($target) !== $driver) {
            return $this->push($job, $name) !== null && $driver->forgetFailed($record->id);
        }

        $envelope = $this->envelopeFor($job);

        if (!$driver->requeueFailed($record->id, $envelope)) {
            return false;
        }

        $this->announceQueued($job, $envelope, $target);

        return true;
    }

    /**
     * Store jobs of one connection in order. Unique jobs go one at a time, since
     * only a single push tells whether that job was refused.
     *
     * @param string $name
     * @param array<int, array{JobInterface, Envelope}> $entries
     * @return int
     */
    protected function storeMany(string $name, array $entries): int
    {
        $driver = $this->connection($name);

        if ($this->busFor(JobQueued::class) === null) {
            return $driver->pushMany(array_column($entries, 1));
        }

        $stored = 0;
        $batch = [];

        foreach ($entries as [$job, $envelope]) {
            if ($envelope->uniqueKey === null) {
                $batch[] = [$job, $envelope];
                continue;
            }

            $stored += $this->storeBatch($name, $batch);
            $batch = [];

            if ($driver->push($envelope)) {
                $stored++;
                $this->announceQueued($job, $envelope, $name);
            }
        }

        return $stored + $this->storeBatch($name, $batch);
    }

    /**
     * Store jobs that cannot be refused and announce each of them.
     *
     * @param string $name
     * @param array<int, array{JobInterface, Envelope}> $batch
     * @return int
     */
    protected function storeBatch(string $name, array $batch): int
    {
        if ($batch === []) {
            return 0;
        }

        $stored = $this->connection($name)->pushMany(array_column($batch, 1));

        foreach ($batch as [$job, $envelope]) {
            $this->announceQueued($job, $envelope, $name);
        }

        return $stored;
    }

    /**
     * Emit the signal for a stored job, after commit when it was stored inside a transaction.
     *
     * @param JobInterface $job
     * @param Envelope $envelope
     * @param string $name
     * @return void
     */
    protected function announceQueued(JobInterface $job, Envelope $envelope, string $name): void
    {
        $build = static fn() => new JobQueued(
            $name,
            $envelope->queue,
            $envelope->id,
            $job::class,
            $job,
            $envelope->priority,
            $envelope->createdAt,
            $envelope->availableAt
        );

        if ($this->connection($name) instanceof DatabaseDriver) {
            $this->emitAfterCommit(JobQueued::class, $build, $this->databaseOf($name));

            return;
        }

        $this->emit(JobQueued::class, $build);
    }

    /**
     * Get the database connection a queue connection stores its jobs on.
     *
     * @param string $name
     * @return string|null
     */
    protected function databaseOf(string $name): ?string
    {
        return $this->config()['connections'][$name]['connection'] ?? null;
    }

    /**
     * Create a payload string from the given job.
     *
     * @param JobInterface $job
     * @return string
     */
    protected function createPayload(JobInterface $job): string
    {
        return serialize([
            'job' => $job,
            'data' => [
                'jobId' => $job->getJobId(),
                'queue' => $job->queue(),
                'tries' => $job->tries(),
                'retryAfter' => $job->retryAfter(),
            ],
        ]);
    }

    /**
     * Unserialize the job from payload.
     *
     * @param string $payload
     * @return JobInterface
     * @throws QueueException
     */
    public function unserializeJob(string $payload): JobInterface
    {
        try {
            $data = @unserialize($payload);
        } catch (\Throwable $e) {
            throw new QueueException("Failed to unserialize job: " . $e->getMessage(), 0, $e);
        }

        // A payload that is corrupt, is not a job, or names a class that no
        // longer exists yields something other than a JobInterface.
        if (!is_array($data) || !($data['job'] ?? null) instanceof JobInterface) {
            throw new QueueException('Failed to unserialize job: the payload does not contain a valid job.');
        }

        return $data['job'];
    }

    /**
     * Build the driver-facing envelope for a job, stamping it with a job id.
     *
     * @param JobInterface $job
     * @return Envelope
     */
    protected function envelopeFor(JobInterface $job): Envelope
    {
        $id = $this->generateJobId();
        $job->setJobId($id);

        $now = ($this->clock)();

        return new Envelope(
            $id,
            $job->queue(),
            $this->createPayload($job),
            $now + $job->delay(),
            (int) $this->optional($job, 'priority', 0),
            $this->uniqueKeyFor($job),
            $now
        );
    }

    /**
     * Get the connection a job asks for, or the given fallback.
     *
     * @param JobInterface $job
     * @param string|null $fallback
     * @return string|null
     */
    protected function connectionFor(JobInterface $job, ?string $fallback): ?string
    {
        return $this->optional($job, 'connection', null) ?? $fallback;
    }

    /**
     * Derive the uniqueness key of a job, or null when it is not unique.
     *
     * @param JobInterface $job
     * @return string|null
     */
    protected function uniqueKeyFor(JobInterface $job): ?string
    {
        $id = $this->optional($job, 'uniqueId', null);

        if ($id === null) {
            return null;
        }

        $key = $job::class . ':' . $id;

        // Keeps the key inside common index length limits.
        return strlen($key) > 191 ? $job::class . ':' . sha1($key) : $key;
    }

    /**
     * Read an optional job setting
     *
     * @param JobInterface $job
     * @param string $method
     * @param mixed $default
     * @return mixed
     */
    protected function optional(JobInterface $job, string $method, mixed $default): mixed
    {
        return method_exists($job, $method) ? $job->{$method}() : $default;
    }

    /**
     * Generate a unique job ID.
     *
     * @return string
     */
    protected function generateJobId(): string
    {
        return uniqid('job_', true);
    }

    /**
     * Format exception for storage.
     *
     * @param \Throwable $exception
     * @return string
     */
    protected function formatException(\Throwable $exception): string
    {
        return sprintf(
            "%s: %s in %s:%d\nStack trace:\n%s",
            JobProcessException::classOf($exception),
            $exception->getMessage(),
            $exception->getFile(),
            $exception->getLine(),
            $exception instanceof JobProcessException ? $exception->originalTrace : $exception->getTraceAsString()
        );
    }

    /**
     * Set the default queue name.
     *
     * @param string $queue
     * @return void
     */
    public function setDefaultQueue(string $queue): void
    {
        $this->defaultQueue = $queue;
    }

    /**
     * Get the default queue name.
     *
     * @return string
     */
    public function getDefaultQueue(): string
    {
        return $this->defaultQueue;
    }

    /**
     * Build the driver for a named connection.
     *
     * @param string $name
     * @return QueueDriver
     * @throws QueueException
     */
    protected function makeDriver(string $name): QueueDriver
    {
        $connection = $this->config()['connections'][$name] ?? null;

        if ($connection === null) {
            throw new QueueException("Queue connection [{$name}] is not configured.");
        }

        $driver = $connection['driver'] ?? $name;
        $connection['name'] = $name;

        if (isset($this->customDrivers[$driver])) {
            return ($this->customDrivers[$driver])($connection, $this->clock);
        }

        return match ($driver) {
            'database' => new DatabaseDriver($connection, $this->clock),
            'redis' => new RedisDriver($connection, null, $this->clock),
            'memory', 'array' => new MemoryDriver($connection, $this->clock),
            default => throw new QueueException("Queue driver [{$driver}] is not supported."),
        };
    }

    /**
     * Resolve the queue config, filling gaps from the built-in defaults
     *
     * @return array<string, mixed>
     */
    protected function config(): array
    {
        if ($this->config !== null) {
            return $this->config;
        }

        $defaults = [
            'default' => 'database',
            'connections' => [
                'database' => ['driver' => 'database'],
                'redis' => ['driver' => 'redis'],
                'memory' => ['driver' => 'memory'],
            ],
        ];

        try {
            $configured = config('queue');
        } catch (\Throwable) {
            $configured = null;
        }

        return $this->config = is_array($configured)
            ? array_replace_recursive($defaults, $configured)
            : $defaults;
    }
}
