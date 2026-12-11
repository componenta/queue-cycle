<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Internal;

use RuntimeException;
use Throwable;

/** @internal Retains both the original queue error and the session restoration error. */
final class SessionRestoreFailure extends RuntimeException
{
    public function __construct(public readonly Throwable $operationError, Throwable $restoreError)
    {
        parent::__construct('A queue operation and restoration of its database session both failed.', 0, $restoreError);
    }
}
