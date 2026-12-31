<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Tests;

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\Schema;
use Componenta\Queue\Cycle\SqliteQueue;
use Componenta\Queue\Exception\MessageConflictException;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\Message;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\OperationOutcome;
use Cycle\Database\Config\SQLiteDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\Driver\SQLite\SQLiteDriver;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class SqliteTransactionTest extends TestCase
{
    private UnconfirmedSqliteDriver $driver;
    private SqliteQueue $queue;
    private JsonMessageCodec $codec;

    protected function setUp(): void
    {
        $this->driver = UnconfirmedSqliteDriver::create(new SQLiteDriverConfig());
        $database = new Database('queue', '', $this->driver);
        $database->execute('PRAGMA foreign_keys = ON');
        Schema::install($database);
        $this->codec = new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));
        $this->queue = new SqliteQueue(
            $database,
            new QueueConfig('jobs', 10_000, 3, 60_000, 60_000, 2_000, 10, 10),
            $this->codec,
        );
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testSessionFailureAfterFinishingTheTransactionRetainsTheOriginalCause(bool $conflicting): void
    {
        $publisher = $this->queue->publisher();
        $type = new MessageType('test.order', 1);
        if ($conflicting) {
            $publisher->publish(new Message('order', $type, 'first'));
        }

        $this->driver->execute('PRAGMA busy_timeout = 1500');
        $this->driver->unconfirmed = 'restore';
        try {
            $publisher->publish(new Message('order', $type, 'second'));
            self::fail('A failed session restore must be reported.');
        } catch (TransportException $error) {
            self::assertSame(OperationOutcome::Indeterminate, $error->outcome);
            $cause = $error->getPrevious();
            if ($conflicting) {
                self::assertInstanceOf(MessageConflictException::class, $cause->operationError);
                $cause = $cause->getPrevious();
            }
            self::assertSame('Session no longer available.', $cause?->getMessage());
        } finally {
            $this->driver->unconfirmed = null;
        }
    }

    #[TestWith(['begin', OperationOutcome::NotApplied, null])]
    #[TestWith(['commit', OperationOutcome::Indeterminate, 'second'])]
    #[TestWith(['rollback', OperationOutcome::Indeterminate, 'first'])]
    public function testUnconfirmedTransactionReportsTheOutcomeWithoutRepeatingPublication(
        string $failure,
        OperationOutcome $outcome,
        ?string $storedBody,
    ): void {
        $publisher = $this->queue->publisher();
        $message = new Message('order', new MessageType('test.order', 1), 'first');
        if ($failure === 'rollback') {
            $publisher->publish($message);
        }

        $this->driver->unconfirmed = $failure;
        try {
            $publisher->publish(new Message('order', $message->type, 'second'));
            self::fail('An unconfirmed transaction must be reported to the publisher.');
        } catch (TransportException $error) {
            self::assertSame($outcome, $error->outcome);
            $cause = $error->getPrevious();
            self::assertNotNull($cause);
            if ($failure === 'rollback') {
                self::assertInstanceOf(MessageConflictException::class, $cause->operationError);
                self::assertSame('The database did not confirm rollback.', $cause->getPrevious()?->getMessage());
            }
        } finally {
            $this->driver->unconfirmed = null;
        }

        $receiver = $this->queue->receiver();
        $delivery = $receiver->receive();
        if ($storedBody !== null) {
            self::assertNotNull($delivery);
            self::assertSame($storedBody, $this->codec->decode($delivery->raw())->body);
            $delivery->acknowledge();
            self::assertNull($receiver->receive());
        } else {
            self::assertNull($delivery);
        }
    }
}

/** A real SQLite connection that can withhold one transaction acknowledgement. */
final class UnconfirmedSqliteDriver extends SQLiteDriver
{
    public ?string $unconfirmed = null;

    public function execute(string $query, array $parameters = []): int
    {
        if ($this->unconfirmed === 'offline') {
            throw new \RuntimeException('Session no longer available.');
        }

        return parent::execute($query, $parameters);
    }

    public function beginTransaction(?string $isolationLevel = null): bool
    {
        return $this->unconfirmed !== 'begin' && parent::beginTransaction($isolationLevel);
    }

    public function commitTransaction(): bool
    {
        return $this->confirm(parent::commitTransaction(), 'commit');
    }

    public function rollbackTransaction(): bool
    {
        return $this->confirm(parent::rollbackTransaction(), 'rollback');
    }

    private function confirm(bool $confirmed, string $operation): bool
    {
        if ($this->unconfirmed === 'restore') {
            $this->unconfirmed = 'offline';
        }
        return $confirmed && $this->unconfirmed !== $operation;
    }
}
