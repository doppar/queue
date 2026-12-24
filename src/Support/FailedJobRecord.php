<?php

namespace Doppar\Queue\Support;

final readonly class FailedJobRecord
{
    /**
     * @param string|int $id
     * @param string $connection
     * @param string $queue
     * @param string $payload
     * @param string $exception
     * @param int $failedAt Unix time
     */
    public function __construct(
        public string|int $id,
        public string $connection,
        public string $queue,
        public string $payload,
        public string $exception,
        public int $failedAt,
    ) {}

    /**
     * Describe the stored job without unserializing it.
     *
     * @return PayloadSummary
     */
    public function summary(): PayloadSummary
    {
        return PayloadSummary::from($this->payload);
    }

    /**
     * Position of this record in the failed list, to fetch the page after it.
     *
     * @return string
     */
    public function cursor(): string
    {
        return $this->failedAt . '-' . $this->id;
    }

    /**
     * Split a cursor into its time and id.
     *
     * @param string|null $cursor
     * @return array{int, string}|null
     * @throws \InvalidArgumentException
     */
    public static function parseCursor(?string $cursor): ?array
    {
        if ($cursor === null) {
            return null;
        }

        if (preg_match('/^(\d+)-(\d+)$/', $cursor, $match) !== 1) {
            throw new \InvalidArgumentException('The failed job cursor is not valid.');
        }

        return [(int) $match[1], $match[2]];
    }
}
