<?php

namespace Doppar\Queue\Signals;

use Doppar\Queue\Support\WorkerRecord;

final readonly class WorkerStopped
{
    /**
     * @param WorkerRecord $worker
     * @param string $reason
     */
    public function __construct(
        public WorkerRecord $worker,
        public string $reason,
    ) {}
}
