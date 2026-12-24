<?php

namespace Doppar\Queue\Exceptions;

class JobProcessException extends \RuntimeException
{
    /**
     * Longest message and trace sent between the processes, in bytes
     */
    private const MAX_TEXT = 65536;

    /**
     * @param string $originalClass
     * @param string $message
     * @param int $code
     * @param string $file
     * @param int $line
     * @param string $originalTrace
     */
    public function __construct(
        public readonly string $originalClass,
        string $message,
        int $code,
        string $file,
        int $line,
        public readonly string $originalTrace,
    ) {
        parent::__construct($message, $code);

        $this->file = $file;
        $this->line = $line;
    }

    /**
     * Encode an exception to hand it to the parent process.
     *
     * @param \Throwable $exception
     * @return string
     */
    public static function encode(\Throwable $exception): string
    {
        return json_encode([
            'class' => $exception::class,
            'message' => substr($exception->getMessage(), 0, self::MAX_TEXT),
            'code' => (int) $exception->getCode(),
            'file' => $exception->getFile(),
            'line' => $exception->getLine(),
            'trace' => substr($exception->getTraceAsString(), 0, self::MAX_TEXT),
        ], JSON_THROW_ON_ERROR | JSON_INVALID_UTF8_SUBSTITUTE);
    }

    /**
     * Rebuild an encoded exception, or null when the text is incomplete.
     *
     * @param string $encoded
     * @return self|null
     */
    public static function decode(string $encoded): ?self
    {
        $data = json_decode($encoded, true);

        if (!is_array($data) || !isset($data['class'])) {
            return null;
        }

        return new self($data['class'], $data['message'], $data['code'], $data['file'], $data['line'], $data['trace']);
    }

    /**
     * Get the class an exception had where it was thrown.
     *
     * @param \Throwable $exception
     * @return string
     */
    public static function classOf(\Throwable $exception): string
    {
        return $exception instanceof self ? $exception->originalClass : $exception::class;
    }
}
