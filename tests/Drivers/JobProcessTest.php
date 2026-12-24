<?php

namespace Doppar\Queue\Tests\Drivers;

use Doppar\Queue\Drivers\RedisDriver;
use Doppar\Queue\QueueManager;
use Doppar\Queue\Tests\Mock\Jobs\ProcessJob;
use Doppar\Queue\Tests\Mock\Jobs\SleepJob;
use Doppar\Queue\Tests\Support\NeedsBackend;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;
use Predis\Client;

/**
 * Jobs with a timeout run in a process of their own. What goes wrong there must
 * reach the worker, the failed store and the monitor. Uses real processes.
 */
#[Group('concurrency')]
class JobProcessTest extends TestCase
{
    use NeedsBackend;

    private Client $client;

    private string $prefix;

    private QueueManager $manager;

    protected function setUp(): void
    {
        if (!extension_loaded('pcntl') || !function_exists('proc_open')) {
            $this->backendUnavailable('pcntl and proc_open are required.');
        }

        $this->client = RedisDriverTest::redisClient();

        try {
            $this->client->ping();
        } catch (\Throwable $e) {
            $this->backendUnavailable('Redis is not reachable: ' . $e->getMessage());
        }

        $this->prefix = '{dqproc_' . bin2hex(random_bytes(6)) . '}';
        $this->manager = new QueueManager(['default' => 'redis', 'connections' => ['redis' => ['driver' => 'redis']]]);
        $this->manager->extend('redis', fn() => new RedisDriver(['prefix' => $this->prefix], $this->client));
    }

    protected function tearDown(): void
    {
        if (!isset($this->client)) {
            return;
        }

        $cursor = '0';

        do {
            [$cursor, $keys] = $this->client->scan($cursor, ['MATCH' => $this->prefix . ':*', 'COUNT' => 500]);

            if ($keys !== []) {
                $this->client->del($keys);
            }
        } while ($cursor !== '0');
    }

    /**
     * Run the next job in a real worker and return what the worker printed.
     */
    private function work(): string
    {
        $process = proc_open(
            [PHP_BINARY, __DIR__ . '/../Support/process_job_worker.php', base64_encode(json_encode([
                'url' => getenv('QUEUE_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379',
                'db' => (int) (getenv('QUEUE_TEST_REDIS_DB') ?: 15),
                'prefix' => $this->prefix,
            ]))],
            [1 => ['pipe', 'w'], 2 => ['file', '/dev/null', 'w']],
            $pipes
        );

        $output = stream_get_contents($pipes[1]);
        fclose($pipes[1]);
        proc_close($process);

        return $output;
    }

    private function failureOf(string $mode): string
    {
        $this->manager->push(new ProcessJob($mode));
        $output = $this->work();

        $this->assertSame(1, $this->manager->connection()->countFailed(), $output);

        return $this->manager->failedPage(1)[0]->exception;
    }

    public function testTheRealExceptionReachesTheFailedStore(): void
    {
        $exception = $this->failureOf('throw');

        $this->assertStringStartsWith('DomainException: the real reason in ', $exception);
        $this->assertStringContainsString('ProcessJob.php:', $exception);
        $this->assertStringContainsString('ProcessJob->handle()', $exception);
    }

    public function testAVeryLongMessageIsCutInsteadOfBlockingTheJob(): void
    {
        $exception = $this->failureOf('large');

        $this->assertStringStartsWith('DomainException: xxxx', $exception);
        $this->assertLessThan(200_000, strlen($exception));
    }

    public function testAFatalErrorIsReportedWithItsMessage(): void
    {
        $this->assertStringContainsString('Allowed memory size', $this->failureOf('fatal'));
    }

    public function testAnEarlyExitAndATimeoutKeepTheirOwnMessages(): void
    {
        $this->assertStringContainsString('Job process exited with code 7', $this->failureOf('exit'));
        $this->manager->connection()->flushFailed();
        $this->assertStringContainsString('JobTimeoutException', $this->failureOf('hang'));
    }

    public function testAJobMayDispatchFromItsOwnProcess(): void
    {
        $this->manager->push(new ProcessJob('dispatch'));
        $output = $this->work();

        $this->assertSame(0, $this->manager->connection()->countFailed(), $output);
        $this->assertSame(1, $this->manager->size());
    }

    public function testTheWorkerKeepsReportingWhileAJobRuns(): void
    {
        $this->manager->push(new SleepJob(3));

        $this->assertGreaterThanOrEqual(2, substr_count($this->work(), 'heartbeat busy'));
        $this->assertSame([], $this->manager->workers(), 'the worker signs off when it stops');
    }
}
