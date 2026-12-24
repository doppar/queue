<?php

namespace Doppar\Queue\Commands;

use Phaseolies\Console\Schedule\Command;
use Doppar\Queue\Commands\Concerns\ReadsOptions;
use Doppar\Queue\QueueManager;

class QueuePauseCommand extends Command
{
    use ReadsOptions;

    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $name = 'queue:pause {--queue=default} {--connection=}';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Stop workers from taking jobs of a queue';

    /**
     * Execute the console command.
     *
     * @return int
     */
    public function handle(): int
    {
        $queue = $this->stringOption('queue') ?? 'default';
        $connection = $this->stringOption('connection');

        try {
            app(QueueManager::class)->pause($queue, $connection);
        } catch (\Throwable $e) {
            $this->error('✖ ' . $e->getMessage());

            return Command::FAILURE;
        }

        $this->info("✔ Queue [{$queue}] is paused. Workers finish their current job first.");

        return Command::SUCCESS;
    }
}
