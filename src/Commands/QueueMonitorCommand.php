<?php

namespace Doppar\Queue\Commands;

use Phaseolies\Console\Schedule\Command;
use Doppar\Queue\Commands\Concerns\ReadsOptions;
use Doppar\Queue\Exceptions\QueueException;
use Doppar\Queue\QueueManager;

class QueueMonitorCommand extends Command
{
    use ReadsOptions;

    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $name = 'queue:monitor {--connection=}';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Monitor queue statistics';

    /**
     * Execute the console command.
     *
     * @return int
     */
    public function handle(): int
    {
        $manager = app(QueueManager::class);
        $connection = $this->stringOption('connection');
        $driver = $manager->connection($connection);
        $paused = $this->pausedQueues($manager, $connection);

        // Create table for queue statistics
        $table = $this->createTable();
        $table->setHeaders(['Queue', 'Ready', 'Delayed', 'Processing', 'Status']);

        $queues = array_unique([...$driver->queues(), ...$paused]);
        sort($queues);

        foreach ($queues as $queue) {
            $stats = $driver->stats($queue);

            $table->addRow([
                $queue,
                $stats['ready'],
                $stats['delayed'],
                $stats['reserved'],
                in_array($queue, $paused, true) ? 'paused' : 'running',
            ]);
        }

        // Render queue table
        $this->newLine();
        $this->info("Queue Statistics (connection: " . ($connection ?? $manager->getDefaultConnection()) . ")");
        $table->render();

        // Failed jobs table
        $failedTable = $this->createTable();
        $failedTable->setHeaders(['Metric', 'Value']);
        $failedTable->addRow(['Failed Jobs', $driver->countFailed()]);

        $this->info("\nFailed Jobs Summary");
        $failedTable->render();

        $this->renderWorkers($manager, $connection);

        return Command::SUCCESS;
    }

    /**
     * Get the paused queues, or none when the connection cannot tell.
     *
     * @param QueueManager $manager
     * @param string|null $connection
     * @return array<int, string>
     */
    protected function pausedQueues(QueueManager $manager, ?string $connection): array
    {
        try {
            return $manager->isMonitorable($connection) ? $manager->pausedQueues($connection) : [];
        } catch (QueueException) {
            return [];
        }
    }

    /**
     * Render the workers of the connection.
     *
     * @param QueueManager $manager
     * @param string|null $connection
     * @return void
     */
    protected function renderWorkers(QueueManager $manager, ?string $connection): void
    {
        if (!$manager->isMonitorable($connection)) {
            return;
        }

        $this->info("\nWorkers");

        try {
            $workers = $manager->workers($connection);
        } catch (QueueException $e) {
            $this->error($e->getMessage());

            return;
        }

        $table = $this->createTable();
        $table->setHeaders(['Worker', 'Queues', 'Status', 'Current Job', 'Processed', 'Failed', 'Memory']);

        foreach ($workers as $worker) {
            $table->addRow([
                "{$worker->host}:{$worker->pid}",
                implode(',', $worker->queues),
                $worker->status($manager->now()),
                $worker->jobClass ?? '-',
                $worker->processed,
                $worker->failed,
                round($worker->memory / 1048576) . 'MB',
            ]);
        }

        $table->render();
    }
}
