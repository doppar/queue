<?php

namespace Doppar\Queue\Signals;

use Doppar\Queue\Contracts\JobInterface;

final readonly class JobFailed extends JobSignal
{
    /**
     * @param string $connection
     * @param string $queue
     * @param string|null $jobId
     * @param string|null $jobClass
     * @param JobInterface|null $job
     * @param int $attempt
     * @param float|null $runtime
     * @param string|int|null $failedId
     * @param \Throwable $exception
     * @param string $exceptionClass
     */
    public function __construct(
        string $connection,
        string $queue,
        ?string $jobId,
        ?string $jobClass,
        public ?JobInterface $job,
        public int $attempt,
        public ?float $runtime,
        public string|int|null $failedId,
        public \Throwable $exception,
        public string $exceptionClass,
    ) {
        parent::__construct($connection, $queue, $jobId, $jobClass);
    }
}
