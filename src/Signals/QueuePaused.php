<?php

namespace Doppar\Queue\Signals;

final readonly class QueuePaused
{
    /**
     * @param string $connection
     * @param string $queue
     */
    public function __construct(
        public string $connection,
        public string $queue,
    ) {}
}
