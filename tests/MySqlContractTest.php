<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Tests;

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Cycle\MySqlQueue;
use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\Schema;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\OperationOutcome;
use Cycle\Database\Config\MySQL\DsnConnectionConfig;
use Cycle\Database\Config\MySQLDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\Driver\MySQL\MySQLDriver;
use PDO;

final class MySqlContractTest extends NativeSqlQueueContract
{
    private ?PDO $admin = null;
    private ?string $schema = null;
    private string $dsn;
    private string $user;
    private string $password;

    protected function setUp(): void
    {
        $port = getenv('QUEUE_TEST_MYSQL_PORT');
        if ($port === false || $port === '') {
            self::markTestSkipped('Set QUEUE_TEST_MYSQL_PORT to an isolated loopback MySQL test server.');
        }
        self::assertMatchesRegularExpression('/\A[1-9]\d{0,4}\z/', $port);
        self::assertLessThanOrEqual(65535, (int) $port);

        $this->user = (string) (getenv('QUEUE_TEST_MYSQL_USER') ?: 'root');
        $this->password = (string) getenv('QUEUE_TEST_MYSQL_PASSWORD');
        $this->dsn = 'mysql:host=127.0.0.1;port=' . $port . ';charset=utf8mb4';
        $this->admin = new PDO($this->dsn, $this->user, $this->password, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
        $this->schema = 'queue_test_' . bin2hex(random_bytes(6));
        $this->admin->exec('CREATE DATABASE ' . $this->schema . ' CHARACTER SET utf8mb4');

        $this->database = $this->connect($this->schema);
        Schema::install($this->database);
    }

    protected function tearDown(): void
    {
        if (isset($this->database)) {
            unset($this->database);
        }
        if ($this->admin !== null && $this->schema !== null) {
            $this->admin->exec('DROP DATABASE IF EXISTS ' . $this->schema);
        }
    }

    public function testConnectionFailureBeforeQueueOperationsIsNotApplied(): void
    {
        $database = $this->connect($this->schema . '_missing');
        $codec = new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));
        $queue = new MySqlQueue($database, new QueueConfig('jobs', 10_000, 10, 0, 0, 2_000, 10, 10), $codec);
        $message = new Message('before-connection', new MessageType('test.connection', 1), 'recoverable');

        $operations = [
            'publish' => static fn () => $queue->publisher()->publish($message),
            'receive' => static fn () => $queue->receiver()->receive(),
            'install' => static fn () => Schema::install($database),
            'stage' => static fn () => $queue->transactionalPublisher()->stage($message),
        ];
        foreach ($operations as $name => $operation) {
            try {
                $operation();
                self::fail("$name should report that its connection attempt failed.");
            } catch (TransportException $error) {
                self::assertSame(OperationOutcome::NotApplied, $error->outcome, $name);
                self::assertInstanceOf(\PDOException::class, $error->getPrevious(), $name);
            }
        }
    }

    public function testMySqlLockBudgetMustAllowAtLeastOneSecond(): void
    {
        $codec = new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));
        $queue = $this->newQueue(new QueueConfig('jobs', 10_000, 10, 0, 0, 1_000, 10, 10), $codec);
        self::assertNull($queue->receiver()->receive());

        $this->expectException(\Componenta\Queue\Exception\UnsupportedFeatureException::class);
        $this->expectExceptionMessage('at least one second');
        $this->newQueue(new QueueConfig('jobs', 10_000, 10, 0, 0, 999, 10, 10), $codec);
    }

    public function testInstallProtectsTheCallerTransactionAndExistingTables(): void
    {
        $this->database->begin();
        try {
            try {
                Schema::install($this->database);
                self::fail('Installing the schema must not implicitly commit application work.');
            } catch (TransportException $error) {
                self::assertSame(OperationOutcome::NotApplied, $error->outcome);
                self::assertStringContainsString('cannot join an application transaction', $error->getMessage());
            }
            self::assertSame(1, $this->database->getDriver()->getTransactionLevel());
        } finally {
            $this->database->rollback();
        }

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('requires both queue table names to be unused');
        Schema::install($this->database);
    }

    public function testCleanupSkipsLockedFailureHistoryUntilReleased(): void
    {
        [$queue, $id, $receiver] = $this->discardedHistory('locked', 'locked-once');
        $receiver->close();

        self::assertNotNull($this->schema);
        $other = $this->connect($this->schema);
        $other->begin();
        try {
            $lock = $other->query('SELECT failure_id FROM queue_failures WHERE failure_id = :id FOR UPDATE', ['id' => $id]);
            self::assertSame($id, $lock->fetch()['failure_id']);
            $lock->close();

            $blocked = $queue->cleanup(10);
            self::assertSame(0, $blocked->messagesDeleted);
            self::assertSame(0, $blocked->historiesDetached);
            self::assertSame(0, $blocked->failuresDeleted);
        } finally {
            $other->rollback();
        }

        $released = $queue->cleanup(10);
        self::assertSame(1, $released->messagesDeleted);
        self::assertSame(1, $released->historiesDetached);
        self::assertSame(0, $released->failuresDeleted);
        self::assertNotNull($queue->failures()->find($id));
    }

    private function connect(string $schema): Database
    {
        $driver = MySQLDriver::create(new MySQLDriverConfig(
            connection: new DsnConnectionConfig(
                dsn: $this->dsn . ';dbname=' . $schema,
                user: $this->user,
                password: $this->password === '' ? null : $this->password,
                options: [\Pdo\Mysql::ATTR_INIT_COMMAND => 'SET NAMES utf8mb4'],
            ),
            reconnect: false,
            timezone: 'UTC',
            queryCache: false,
        ));

        return new Database('queue', '', $driver);
    }

    public function testMissingFailureTablePreventsConsumptionWithoutTouchingTheMessage(): void
    {
        $config = new QueueConfig('jobs', 10_000, 3, 0, 0, 2_000, 10, 10);
        $queue = $this->newQueue($config, $this->wire());
        $queue->publisher()->publish(new Message('queued', new MessageType('test.work', 1), 'pending'));
        $this->database->execute('RENAME TABLE queue_failures TO held_failures');
        try {
            $this->newQueue($config, $this->wire())->receiver()->receive();
            self::fail('Both tables are required before consumption.');
        } catch (\Componenta\Queue\Exception\UnsupportedFeatureException $error) {
            self::assertStringContainsString('Both MySQL queue tables', $error->getMessage());
        } finally {
            $this->database->execute('RENAME TABLE held_failures TO queue_failures');
        }

        $delivery = $queue->receiver()->receive();
        self::assertNotNull($delivery);
        self::assertSame(1, $delivery->metadata()->deliveryCount);
        $delivery->acknowledge();
    }

    public function testPublicationAndRenewalCanShareTheSameDatabaseTimestamp(): void
    {
        $queue = $this->newQueue(new QueueConfig('jobs', 10_000, 3, 0, 0, 2_000, 10, 10), $this->wire());
        $this->database->execute('SET SESSION timestamp = 1700000000');
        try {
            $queue->publisher()->publish(new Message('same-time', new MessageType('test.work', 1), 'pending'));
            $receiver = $queue->receiver();
            $delivery = $receiver->receive();
            self::assertNotNull($delivery);
            $lease = $delivery->lease();
            self::assertNotNull($lease);
            self::assertSame(1700000010, $lease->renew(10_000)->expiresAt->getTimestamp());
            $delivery->acknowledge();
            self::assertNull($receiver->receive());
        } finally {
            $this->database->execute('SET SESSION timestamp = DEFAULT');
        }
    }

    public function testDatabaseClockCarriesMillisecondsAcrossPublicationAndRenewal(): void
    {
        $queue = $this->newQueue(new QueueConfig('jobs', 10_000, 3, 0, 0, 2_000, 10, 10), $this->wire());
        $receiver = $queue->receiver();
        $this->database->execute('SET SESSION timestamp = 1700000000.875');
        try {
            $queue->publisher()->publish(new Message('delayed', new MessageType('test.work', 1), 'pending'), 1_375);
            $this->database->execute('SET SESSION timestamp = 1700000002.249');
            self::assertNull($receiver->receive());
            $this->database->execute('SET SESSION timestamp = 1700000002.250');
            $delivery = $receiver->receive();
            self::assertNotNull($delivery);
            $lease = $delivery->lease();
            self::assertNotNull($lease);
            self::assertSame('1700000003.000000', $lease->renew(750)->expiresAt->format('U.u'));
            self::assertSame('1700000003.249000', $lease->renew(999)->expiresAt->format('U.u'));
            self::assertSame('1700000003.250000', $lease->renew(1_000)->expiresAt->format('U.u'));
            self::assertSame('1700000004.125000', $lease->renew(1_875)->expiresAt->format('U.u'));

            $other = $queue->receiver();
            $this->database->execute('SET SESSION timestamp = 1700000004.124');
            self::assertNull($other->receive());
            $this->database->execute('SET SESSION timestamp = 1700000004.125');
            try {
                $delivery->acknowledge();
                self::fail('The previous owner cannot settle at the exact expiration instant.');
            } catch (DeliveryLostException) {
                $reclaimed = $other->receive();
            }
            self::assertNotNull($reclaimed);
            self::assertSame(2, $reclaimed->metadata()->deliveryCount);
            self::assertEquals($delivery->raw(), $reclaimed->raw());
            $reclaimed->acknowledge();
        } finally {
            $this->database->execute('SET SESSION timestamp = DEFAULT');
        }
    }

    public function testSessionSettingsMustPreserveTextAndRejectTruncationBeforeDelivery(): void
    {
        $queue = $this->newQueue(new QueueConfig('jobs', 10_000, 3, 0, 0, 2_000, 10, 10), $this->wire());
        $message = new Message('strict', new MessageType('test.work', 1), 'pending');
        $queue->publisher()->publish($message);
        foreach ([
            "SET SESSION sql_mode = ''",
            'SET SESSION character_set_client = latin1',
            'SET SESSION character_set_connection = latin1',
        ] as $setting) {
            $this->database->execute($setting);
            try {
                $queue->receiver()->receive();
                self::fail('An incompatible session must not reserve work.');
            } catch (\Componenta\Queue\Exception\UnsupportedFeatureException $error) {
                self::assertStringContainsString('strict SQL mode', $error->getMessage());
            } finally {
                $this->database->execute('SET NAMES utf8mb4');
                $this->database->execute("SET SESSION sql_mode = 'STRICT_ALL_TABLES'");
            }
        }

        $delivery = $queue->receiver()->receive();
        self::assertNotNull($delivery);
        self::assertSame(1, $delivery->metadata()->deliveryCount);
        self::assertEquals($message, $this->wire()->decode($delivery->raw()));
        $delivery->acknowledge();
    }

    public function testCleanupIncludesTheExactRetentionDeadline(): void
    {
        $queue = $this->newQueue(new QueueConfig('jobs', 10_000, 3, 250, 250, 2_000, 10, 10), $this->wire());
        $this->database->execute('SET SESSION timestamp = 1700000000.875');
        try {
            $queue->publisher()->publish(new Message('old', new MessageType('test.work', 1), 'pending'));
            $delivery = $queue->receiver()->receive();
            self::assertNotNull($delivery);
            $delivery->fail(new FailureDetails(FailureReason::Handler));
            $failures = $queue->failures();
            $id = $failures->page(new FailureQuery(1))->items[0]->failureId;
            $failures->discard($id);

            $this->database->execute('SET SESSION timestamp = 1700000001.124');
            $early = $queue->cleanup(2);
            self::assertSame(0, $early->messagesDeleted);
            self::assertSame(0, $early->failuresDeleted);
            self::assertNotNull($failures->find($id));

            $this->database->execute('SET SESSION timestamp = 1700000001.125');
            $due = $queue->cleanup(2);
            self::assertSame(1, $due->messagesDeleted);
            self::assertSame(1, $due->failuresDeleted);
            self::assertSame(0, $due->historiesDetached);
            self::assertNull($failures->find($id));
        } finally {
            $this->database->execute('SET SESSION timestamp = DEFAULT');
        }
    }

    public function testPublicationUsesWholeSecondsWithinBudgetAndRestoresTheSession(): void
    {
        $this->database->execute('SET SESSION innodb_lock_wait_timeout = 7');
        $this->database->execute('CREATE TRIGGER observe_timeout BEFORE INSERT ON queue_messages
            FOR EACH ROW SET @observed_timeout = @@SESSION.innodb_lock_wait_timeout');
        foreach ([1_000 => 1, 1_999 => 1, 2_000 => 2] as $budget => $seconds) {
            $queue = $this->newQueue(new QueueConfig('jobs', 10_000, 3, 0, 0, $budget, 10, 10), $this->wire());
            $queue->publisher()->publish(new Message("budget-$budget", new MessageType('test.work', 1), 'pending'));
            $row = $this->database->query(
                'SELECT @observed_timeout AS observed, @@SESSION.innodb_lock_wait_timeout AS restored',
            )->fetch();
            self::assertSame($seconds, (int) $row['observed']);
            self::assertSame(7, (int) $row['restored']);
        }
    }

    protected function newQueue(QueueConfig $config, MessageCodecInterface $codec): MySqlQueue
    {
        return new MySqlQueue($this->database, $config, $codec);
    }
}
