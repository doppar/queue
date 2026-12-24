<?php

namespace Doppar\Queue\Signals;

abstract readonly class JobSignal
{
    /**
     * @param string $connection
     * @param string $queue
     * @param string|null $jobId
     * @param string|null $jobClass
     */
    public function __construct(
        public string $connection,
        public string $queue,
        public ?string $jobId,
        public ?string $jobClass,
    ) {}
}
