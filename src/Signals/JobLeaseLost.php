<?php

namespace Doppar\Queue\Signals;

use Doppar\Queue\Contracts\JobInterface;

final readonly class JobLeaseLost extends JobSignal
{
    /**
     * @param string $connection
     * @param string $queue
     * @param string|null $jobId
     * @param string|null $jobClass
     * @param JobInterface $job
     * @param int $attempt
     * @param float|null $runtime
     */
    public function __construct(
        string $connection,
        string $queue,
        ?string $jobId,
        ?string $jobClass,
        public JobInterface $job,
        public int $attempt,
        public ?float $runtime,
    ) {
        parent::__construct($connection, $queue, $jobId, $jobClass);
    }
}
