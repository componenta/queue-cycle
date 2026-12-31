<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Tests;

use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\Schema;
use Componenta\Queue\Cycle\SqliteQueue;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\MessageType;
use Componenta\Queue\OperationOutcome;
use Cycle\Database\Config\SQLiteDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\Driver\SQLite\SQLiteDriver;
use PHPUnit\Framework\Attributes\TestWith;

final class SqliteContractTest extends NativeSqlQueueContract
{
    protected function setUp(): void
    {
        $driver = SQLiteDriver::create(new SQLiteDriverConfig());
        $this->database = new Database('queue', '', $driver);
        $this->database->execute('PRAGMA foreign_keys = ON');
        Schema::install($this->database);
    }

    #[TestWith(['0', '1', 'non-string column name'])]
    #[TestWith(['raw_body', '42', 'invalid type'])]
    #[TestWith(['description', '42', 'invalid type'])]
    #[TestWith(['retry_count', "'9223372036854775808'", 'cannot be represented exactly'])]
    #[TestWith(['exception_type', null, 'missing a required field'])]
    public function testRejectsIncompatibleFailureRecordsWithoutReturningPartialData(string $column, ?string $expression, string $reason): void
    {
        $harness = $this->contractQueue();
        $harness->publisher->publish(new Message('id', new MessageType('test.work', 1), 'payload'));
        $receiver = $harness->receiver();
        $receiver->receive()->fail(new FailureDetails(FailureReason::Handler));
        $id = $harness->failures->page(new FailureQuery(1))->items[0]->failureId;

        // A view models an installation whose stored columns differ from the expected schema.
        $this->database->execute('ALTER TABLE queue_failures RENAME TO stored_failures');
        $fields = $column === '0' ? ['1 AS "0"'] : [];
        foreach ($this->database->query('PRAGMA table_info(stored_failures)')->fetchAll() as $field) {
            $name = $field['name'];
            if ($column !== $name) {
                $fields[] = $name;
            } elseif ($expression !== null) {
                $fields[] = "$expression AS $name";
            }
        }
        $this->database->execute('CREATE VIEW queue_failures AS SELECT ' . implode(', ', $fields) . ' FROM stored_failures');

        try {
            $harness->failures->find($id);
            self::fail('Incompatible records must not produce a partial failure.');
        } catch (TransportException $error) {
            self::assertSame(OperationOutcome::NotApplied, $error->outcome);
            self::assertInstanceOf(\UnexpectedValueException::class, $error->getPrevious());
            $detail = $error->getPrevious()->getMessage();
            self::assertStringContainsString($reason, $detail);
            if ($column !== '0') {
                self::assertStringEndsWith($column, $detail);
            }
        }
    }

    public function testFailureInspectionWorksWithWritesDisabledOnTheBorrowedConnection(): void
    {
        $harness = $this->contractQueue();
        $message = new Message('read-only', new MessageType('test.work', 1), 'pending');
        $harness->publisher->publish($message);
        $harness->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
        $this->database->execute('PRAGMA query_only = ON');
        try {
            $page = $harness->failures->page(new FailureQuery(1));
            self::assertCount(1, $page->items);
            $failure = $harness->failures->find($page->items[0]->failureId);
            self::assertNotNull($failure);
            self::assertSame($message->id, $failure->summary->messageId);
            self::assertSame(1, $this->database->query('PRAGMA query_only')->fetch()['query_only']);
        } finally {
            $this->database->execute('PRAGMA query_only = OFF');
        }
    }

    protected function newQueue(QueueConfig $config, MessageCodecInterface $codec): SqliteQueue
    {
        return new SqliteQueue($this->database, $config, $codec);
    }
}
