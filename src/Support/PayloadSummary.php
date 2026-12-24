<?php

namespace Doppar\Queue\Support;

final readonly class PayloadSummary
{
    /**
     * @param string|null $jobClass
     * @param string|null $jobId
     * @param int|null $tries
     */
    public function __construct(
        public ?string $jobClass,
        public ?string $jobId,
        public ?int $tries,
    ) {}

    /**
     * Create a payload summary from a job payload
     *
     * @param string $payload
     * @return self
     */
    public static function from(string $payload): self
    {
        $jobClass = preg_match('/^a:\d+:\{s:3:"job";[OC]:\d+:"([^"]+)"/', $payload, $match) === 1 ? $match[1] : null;
        $data = [];
        $offset = strrpos($payload, 's:4:"data";a:');

        if ($jobClass !== null && $offset !== false) {
            $data = @unserialize(substr($payload, $offset + 11, -1), ['allowed_classes' => false]);
        }

        return new self(
            $jobClass,
            isset($data['jobId']) ? (string) $data['jobId'] : null,
            isset($data['tries']) ? (int) $data['tries'] : null
        );
    }
}
