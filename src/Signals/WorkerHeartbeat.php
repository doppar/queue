<?php

namespace Doppar\Queue\Signals;

use Doppar\Queue\Support\WorkerRecord;

final readonly class WorkerHeartbeat
{
    /**
     * @param WorkerRecord $worker
     */
    public function __construct(
        public WorkerRecord $worker,
    ) {}
}
