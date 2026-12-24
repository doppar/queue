<?php

namespace Doppar\Queue\Concerns;

use Phaseolies\Database\Database;
use Phaseolies\Signals\Contracts\SignalBusInterface;

trait EmitsSignals
{
    /**
     * Get the signal bus when something listens for the given signal.
     *
     * @param class-string $signal
     * @return SignalBusInterface|null
     */
    protected function busFor(string $signal): ?SignalBusInterface
    {
        try {
            $app = app();

            if (!is_object($app) || !method_exists($app, 'has') || !$app->has('signal')) {
                return null;
            }

            $bus = app('signal');

            return $bus instanceof SignalBusInterface && $bus->hasListeners($signal) ? $bus : null;
        } catch (\Throwable) {
            return null;
        }
    }

    /**
     * Emit a signal without ever letting a listener break the queue.
     *
     * @param class-string $signal
     * @param \Closure(): object $build
     * @return void
     */
    protected function emit(string $signal, \Closure $build): void
    {
        try {
            $this->busFor($signal)?->settle($build());
        } catch (\Throwable $e) {
            error_log("Queue signal {$signal} could not be delivered: " . $e->getMessage());
        }
    }

    /**
     * Emit a signal once the open transaction on a database connection commits.
     *
     * @param class-string $signal
     * @param \Closure(): object $build
     * @param string|null $database
     * @return void
     */
    protected function emitAfterCommit(string $signal, \Closure $build, ?string $database): void
    {
        $bus = $this->busFor($signal);

        if ($bus === null) {
            return;
        }

        try {
            if (Database::stageSignal($bus, $build(), $database)) {
                return;
            }
        } catch (\Throwable) {
        }

        $this->emit($signal, $build);
    }
}
