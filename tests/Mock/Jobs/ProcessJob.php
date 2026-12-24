<?php

namespace Doppar\Queue\Tests\Mock\Jobs;

use Doppar\Queue\Job;

/**
 * Runs in its own process, because it has a timeout, and ends in a chosen way.
 */
class ProcessJob extends Job
{
    public function __construct(public string $mode)
    {
        $this->timeout = $mode === 'hang' ? 1 : 20;
    }

    public function handle(): void
    {
        match ($this->mode) {
            'throw' => throw new \DomainException('the real reason', 42),
            'large' => throw new \DomainException(str_repeat('x', 500_000)),
            'fatal' => [ini_set('memory_limit', '40M'), str_repeat('x', 80_000_000)],
            'exit' => exit(7),
            'hang' => sleep(10),
            'dispatch' => (new RecordingJob('child:' . getmypid()))->forceQueue(),
            default => null,
        };
    }

    public function failed(\Throwable $exception): void
    {
        echo 'failed() got ', $exception::class, "\n";
    }
}
