<?php

namespace Doppar\Queue\Signals;

use Doppar\Queue\Support\WorkerRecord;

final readonly class WorkerStarted
{
    /**
     * @param WorkerRecord $worker
     */
    public function __construct(
        public WorkerRecord $worker,
    ) {}
}
