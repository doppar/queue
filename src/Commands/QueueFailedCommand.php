<?php

namespace Doppar\Queue\Commands;

use Phaseolies\Console\Schedule\Command;
use Doppar\Queue\Commands\Concerns\ReadsOptions;
use Doppar\Queue\QueueManager;

class QueueFailedCommand extends Command
{
    use ReadsOptions;

    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $name = 'queue:failed {--connection=}';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'List all failed jobs';

    /**
     * Execute the console command.
     *
     * @return int
     */
    public function handle(): int
    {
        $table = null;

        foreach (app(QueueManager::class)->eachFailed(null, $this->stringOption('connection')) as $job) {
            if ($table === null) {
                $table = $this->createTable();
                $table->setHeaders(['ID', 'Job', 'Queue', 'Failed At']);
            }

            $table->addRow([
                $job->id,
                $job->summary()->jobClass,
                $job->queue,
                date('Y-m-d H:i:s', $job->failedAt),
            ]);
        }

        if ($table === null) {
            $this->info("No failed jobs found.");
            return Command::SUCCESS;
        }

        // Render table
        $table->render();

        return Command::SUCCESS;
    }
}
