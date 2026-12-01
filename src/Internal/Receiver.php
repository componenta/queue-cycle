<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Internal;

use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\DeliveryInterface;
use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\Exception\ReceiverClosedException;
use Componenta\Queue\ReceiverInterface;

/** @internal */
final class Receiver implements ReceiverInterface
{
    private bool $closed = false;
    private ?Delivery $outstanding = null;
    /** @var \Closure(): int */
    private readonly \Closure $clock;
    /** @var \Closure(int): void */
    private readonly \Closure $sleep;

    /**
     * @param (\Closure(): int)|null $clock Monotonic nanosecond source.
     * @param (\Closure(int): void)|null $sleep Interruptible microsecond wait.
     */
    public function __construct(private readonly Store $store, ?\Closure $clock = null, ?\Closure $sleep = null)
    {
        $this->clock = $clock ?? self::nativeNanoseconds(...);
        $this->sleep = $sleep ?? usleep(...);
    }

    public function receive(int $waitMilliseconds = 0): ?DeliveryInterface
    {
        if ($this->closed) {
            throw new ReceiverClosedException('This consumption session is closed.');
        }
        if ($this->outstanding !== null) {
            throw new DeliveryStateException('Settle the outstanding delivery before receiving another.');
        }
        QueueConfig::duration($waitMilliseconds);
        $budget = $waitMilliseconds * 1_000_000;
        $start = $budget === 0 ? 0 : $this->nanoseconds();
        do {
            try {
                $row = $this->store->reserve();
            } catch (IndeterminateOperationException $error) {
                $this->closed = true;
                throw $error;
            }
            if ($row !== null) {
                try {
                    return $this->outstanding = new Delivery($this->store, $row, function (bool $invalidate): void {
                        $this->outstanding = null;
                        $this->closed = $this->closed || $invalidate;
                    });
                } catch (\Throwable $error) {
                    // The reservation is already committed. Retain its expiry recovery
                    // and original construction error; never report a confirmed no-op.
                    $this->closed = true;
                    throw $error;
                }
            }
            if ($budget === 0) {
                return null;
            }
            $remaining = $budget - $this->elapsed($start);
            if ($remaining <= 0) {
                return null;
            }
            ($this->sleep)(max(1, min(1_000_000, $this->store->config->pollIntervalMilliseconds * 1000, intdiv($remaining, 1000))));
            // A wait may return late or be interrupted. Never start another
            // database poll once the caller's polling budget is exhausted.
        } while ($this->elapsed($start) < $budget);

        return null;
    }

    private function nanoseconds(): int
    {
        $now = ($this->clock)();
        if ($now < 0) {
            throw new \RuntimeException('The receiver requires a non-negative monotonic reading.');
        }
        return $now;
    }

    private function elapsed(int $start): int
    {
        $now = $this->nanoseconds();
        if ($now < $start) {
            throw new \RuntimeException('The receiver clock moved backwards.');
        }
        return $now - $start;
    }

    private static function nativeNanoseconds(): int
    {
        $now = hrtime(true);
        if (!is_int($now)) {
            throw new \RuntimeException('The receiver requires a 64-bit monotonic clock.');
        }
        return $now;
    }

    public function close(): void
    {
        $this->closed = true;
        $this->outstanding?->close();
        $this->outstanding = null;
        // The DatabaseInterface/driver was injected; the session does not own that connection.
    }

    /** A consumption session cannot be copied with partially shared ownership. */
    private function __clone(): void
    {
    }
}
