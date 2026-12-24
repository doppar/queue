<?php

namespace Doppar\Queue\Contracts;

use Doppar\Queue\Support\Envelope;
use Doppar\Queue\Support\FailedJobRecord;
use Doppar\Queue\Support\ReservedJob;
use Doppar\Queue\Support\WorkerRecord;

interface MonitorableDriver extends QueueDriver
{
    /**
     * Move a claimed job to the failed store and return the id it got there.
     *
     * @param ReservedJob $job
     * @param string $exception
     * @return string|int|null
     */
    public function moveToFailed(ReservedJob $job, string $exception): string|int|null;

    /**
     * One page of failed jobs, newest first, starting after the given cursor.
     *
     * @param int $limit
     * @param string|null $after
     * @param string|null $queue
     * @return array<int, FailedJobRecord>
     */
    public function failedPage(int $limit = 50, ?string $after = null, ?string $queue = null): array;

    /**
     * Swap a failed job for a queued one in a single atomic step.
     *
     * @param string|int $id
     * @param Envelope $envelope
     * @return bool
     */
    public function requeueFailed(string|int $id, Envelope $envelope): bool;

    /**
     * Unix time the job at the front of a queue became ready, or null when none is.
     *
     * @param string $queue
     * @return int|null
     */
    public function oldestReadyAt(string $queue): ?int;

    /**
     * Stop daemon workers from claiming jobs of a queue.
     *
     * @param string $queue
     * @return void
     */
    public function pauseQueue(string $queue): void;

    /**
     * @param string $queue
     * @return bool
     */
    public function resumeQueue(string $queue): bool;

    /**
     * Names of the paused queues.
     *
     * @return array<int, string>
     */
    public function pausedQueues(): array;

    /**
     * Ask every running daemon worker to stop after its current job.
     *
     * @return void
     */
    public function requestRestart(): void;

    /**
     * A number that changes with every restart request.
     *
     * @return int
     */
    public function restartToken(): int;

    /**
     * Store the latest state of a worker.
     *
     * @param WorkerRecord $worker
     * @return void
     */
    public function saveWorker(WorkerRecord $worker): void;

    /**
     * @param string $id
     * @return bool
     */
    public function forgetWorker(string $id): bool;

    /**
     * Delete workers last seen before the given unix time.
     *
     * @param int $before
     * @return int
     */
    public function pruneWorkers(int $before): int;

    /**
     * Every known worker, including those that stopped reporting.
     *
     * @return array<int, WorkerRecord>
     */
    public function workers(): array;
}
