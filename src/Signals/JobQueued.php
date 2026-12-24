<?php

namespace Doppar\Queue\Signals;

use Doppar\Queue\Contracts\JobInterface;

final readonly class JobQueued extends JobSignal
{
    /**
     * @param string $connection
     * @param string $queue
     * @param string|null $jobId
     * @param string|null $jobClass
     * @param JobInterface $job
     * @param int $priority
     * @param int $queuedAt
     * @param int $availableAt
     */
    public function __construct(
        string $connection,
        string $queue,
        ?string $jobId,
        ?string $jobClass,
        public JobInterface $job,
        public int $priority,
        public int $queuedAt,
        public int $availableAt,
    ) {
        parent::__construct($connection, $queue, $jobId, $jobClass);
    }
}
