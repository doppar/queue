<?php

namespace Doppar\Queue\Signals;

final readonly class FailedJobRetried extends JobSignal
{
    /**
     * @param string $connection
     * @param string $queue
     * @param string|null $jobId
     * @param string|null $jobClass
     * @param string|int $failedId
     * @param string|null $previousJobId
     */
    public function __construct(
        string $connection,
        string $queue,
        ?string $jobId,
        ?string $jobClass,
        public string|int $failedId,
        public ?string $previousJobId,
    ) {
        parent::__construct($connection, $queue, $jobId, $jobClass);
    }
}
