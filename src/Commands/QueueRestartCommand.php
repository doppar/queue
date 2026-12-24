<?php

namespace Doppar\Queue\Commands;

use Phaseolies\Console\Schedule\Command;
use Doppar\Queue\Commands\Concerns\ReadsOptions;
use Doppar\Queue\QueueManager;

class QueueRestartCommand extends Command
{
    use ReadsOptions;

    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $name = 'queue:restart {--connection=}';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Ask running workers to stop after their current job';

    /**
     * Execute the console command.
     *
     * @return int
     */
    public function handle(): int
    {
        $connection = $this->stringOption('connection');

        try {
            app(QueueManager::class)->restartWorkers($connection);
        } catch (\Throwable $e) {
            $this->error('✖ ' . $e->getMessage());

            return Command::FAILURE;
        }

        $this->info('✔ Workers will stop after their current job. Your process manager starts them again.');

        return Command::SUCCESS;
    }
}
