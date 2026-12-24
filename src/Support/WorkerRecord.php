<?php

namespace Doppar\Queue\Support;

final readonly class WorkerRecord
{
    public const IDLE = 'idle';
    public const BUSY = 'busy';
    public const PAUSED = 'paused';
    public const STALLED = 'stalled';
    public const LOST = 'lost';

    /**
     * @param string $id
     * @param string $connection
     * @param array<int, string> $queues
     * @param string $host
     * @param int $pid
     * @param string $state
     * @param int $startedAt
     * @param int $lastSeenAt
     * @param int $expectedBy
     * @param int $processed
     * @param int $failed
     * @param int $memory
     * @param string|null $jobClass
     * @param string|null $jobId
     * @param string|null $jobQueue
     * @param int|null $jobStartedAt
     */
    public function __construct(
        public string $id,
        public string $connection,
        public array $queues,
        public string $host,
        public int $pid,
        public string $state,
        public int $startedAt,
        public int $lastSeenAt,
        public int $expectedBy,
        public int $processed = 0,
        public int $failed = 0,
        public int $memory = 0,
        public ?string $jobClass = null,
        public ?string $jobId = null,
        public ?string $jobQueue = null,
        public ?int $jobStartedAt = null,
    ) {}

    /**
     * The state as seen at the given time, taking missed reports into account.
     *
     * A busy worker past its deadline is stalled: its job outlived the lease and
     * may already be running elsewhere. Any other silent worker is lost.
     *
     * @param int|null $now
     * @return string
     */
    public function status(?int $now = null): string
    {
        if (($now ?? time()) <= $this->expectedBy) {
            return $this->state;
        }

        return $this->state === self::BUSY ? self::STALLED : self::LOST;
    }

    /**
     * Convert the worker record to a JSON string
     *
     * @return string
     */
    public function toJson(): string
    {
        return json_encode(get_object_vars($this), JSON_THROW_ON_ERROR | JSON_INVALID_UTF8_SUBSTITUTE);
    }

    /**
     * Read a stored record, or null when it is not usable.
     *
     * @param string $json
     * @return self|null
     */
    public static function fromJson(string $json): ?self
    {
        $data = json_decode($json, true);

        if (!is_array($data)) {
            return null;
        }

        try {
            return new self(...array_intersect_key($data, get_class_vars(self::class)));
        } catch (\Throwable) {
            return null;
        }
    }
}
