<?php

namespace Doppar\Queue\Commands;

use Phaseolies\Console\Schedule\Command;
use Doppar\Queue\Commands\Concerns\ReadsOptions;
use Doppar\Queue\QueueManager;

class QueueResumeCommand extends Command
{
    use ReadsOptions;

    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $name = 'queue:resume {--queue=default} {--connection=}';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Let workers take jobs of a paused queue again';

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
            $resumed = app(QueueManager::class)->resume($queue, $connection);
        } catch (\Throwable $e) {
            $this->error('✖ ' . $e->getMessage());

            return Command::FAILURE;
        }

        $this->info($resumed ? "✔ Queue [{$queue}] is running again." : "Queue [{$queue}] was not paused.");

        return Command::SUCCESS;
    }
}
