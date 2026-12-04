-- | Static configuration of a consumer.
--
-- 'ConsumerConfig' is the contract between your application and the consumer
-- runtime: it names the jobs table and the consumer-registry table, says how
-- to deserialize a job, and provides the handler ('ccProcessJob') plus its
-- exception fallback ('ccOnException'). Each invocation of 'ccProcessJob' is
-- expected to run in its own database transaction and to be idempotent: a
-- crashed consumer's job will be reclaimed by the monitor on another consumer
-- and retried, so a partial side effect must be safe to re-apply.
--
-- The handler returns a 'Result' wrapping an 'Action'. The 'Ok' / 'Failed'
-- distinction is purely a signal for logging and metrics; both can carry any
-- 'Action'. If 'ccProcessJob' throws, 'ccOnException' is called with the
-- exception and the job and returns the 'Action' directly.
module Database.PostgreSQL.Consumers.Config
  ( Action (..)
  , Result (..)
  , ConsumerConfig (..)
  , hoistConsumer
  ) where

import Control.Exception (SomeException)
import Data.Aeson.Types qualified as A
import Data.Int (Int32)
import Data.Time
import Database.PostgreSQL.PQTypes.FromRow
import Database.PostgreSQL.PQTypes.Interval
import Database.PostgreSQL.PQTypes.Notification
import Database.PostgreSQL.PQTypes.SQL
import Database.PostgreSQL.PQTypes.SQL.Raw

-- | Action to take after a job was processed.
data Action
  = -- | Clear @run_at@ and stamp @finished_at@ with the current time. The
    -- row is kept for auditing and will never be processed again.
    MarkProcessed
  | -- | Set @run_at@ to @NOW() + interval@. The job becomes eligible again
    -- after the given delay.
    RerunAfter Interval
  | -- | Set @run_at@ to the given absolute time.
    RerunAt UTCTime
  | -- | Delete the row from the jobs table.
    Remove
  deriving (Eq, Ord, Show)

-- | Result of processing a job. 'Ok' and 'Failed' both carry an 'Action' and
-- mutate the row in the same way; the distinction is a signal for logging and
-- metrics. Typically you'd use @'Failed' ('RerunAfter' n)@ to indicate that
-- the job was retried due to a recoverable error rather than completing
-- normally.
data Result = Ok Action | Failed Action
  deriving (Eq, Ord, Show)

-- | Config of a consumer.
data ConsumerConfig m idx job = forall row. FromRow row => ConsumerConfig
  { ccJobsTable :: !(RawSQL ())
  -- ^ Name of the database table where jobs are stored. The table needs to have
  -- the following columns in order to be suitable for acting as a job queue:
  --
  -- * __id__ - represents ID of the job. Needs to be a primary key of a type
  -- convertible to text, not nullable.
  --
  -- * __run_at__ - represents the time at which the job will be
  -- processed. Needs to be nullable, of a type comparable with @now()@
  -- (TIMESTAMPTZ is recommended).
  --
  -- Note: a job with run_at set to NULL is never picked for processing. Useful
  -- for storing already processed/expired jobs for debugging purposes.
  --
  -- It's highly recommended to have an index on this column.
  --
  -- * __finished_at__ - represents the time at which job processing was
  -- finished. Needs to be nullable, of a type you can assign @now()@ to
  -- (TIMESTAMPTZ is recommended). NULL means that the job was either never
  -- processed or that it was started and failed at least once.
  --
  -- * __reserved_by__ - represents ID of the consumer that currently processes
  -- the job. Needs to be nullable, of the type corresponding to id in the table
  -- 'ccConsumersTable'. It's recommended (though not neccessary) to make it a
  -- foreign key referencing id in 'ccConsumersTable' with ON DELETE SET NULL.
  --
  -- * __attempts__ - represents number of job processing attempts made so
  -- far. Needs to be not nullable, of type INTEGER. Initial value of a fresh
  -- job should be 0, therefore it makes sense to make the column default to 0.
  -- The counter is incremented when the dispatcher reserves the row, so the
  -- value visible inside 'ccProcessJob' and 'ccOnException' already includes
  -- the currently-running attempt (i.e. it is 1 on the first run).
  , ccConsumersTable :: !(RawSQL ())
  -- ^ Name of a database table where registered consumers are stored. The table
  -- itself needs to have the following columns:
  --
  -- * __id__ - represents ID of a consumer. Needs to be a primary key of the
  -- type SERIAL or BIGSERIAL (recommended).
  --
  -- * __name__ - represents jobs table of the consumer. Needs to be not
  -- nullable, of type TEXT. Allows for tracking consumers of multiple queues
  -- with one table. Set to 'ccJobsTable'.
  --
  -- * __last_activity__ - represents the last registered activity of the
  -- consumer. Needs to be not nullable, of a type comparable with @now()@
  -- (TIMESTAMPTZ is recommended). It's updated periodically by all currently running consumers
  -- every 30 seconds to prove that they are indeed running. They also check for
  -- the registered consumers that didn't update their status for a minute. If
  -- any such consumers are found, they are presumed to be not working and all
  -- the jobs reserved by them are released. This prevents the situation where a
  -- consumer with reserved jobs silently fails (e.g. because of a hard crash)
  -- and these jobs stay locked forever, yet are never processed.
  , ccJobSelectors :: ![SQL]
  -- ^ Fields needed to be selected from the jobs table in order to assemble a
  -- job.
  , ccJobFetcher :: !(row -> job)
  -- ^ Function that transforms the list of fields into a job.
  , ccJobIndex :: !(job -> idx)
  -- ^ Selector for taking out job ID from the job object.
  , ccJobAttempts :: !(job -> Int32)
  -- ^ Selector for taking out the @attempts@ column from the job object.
  -- Needs 'ccJobSelectors' and 'ccJobFetcher' to expose it. It counts
  -- consecutive failed attempts, including the current one, and resets after
  -- a success. See "Database.PostgreSQL.Consumers.RetryStrategy" for
  -- 'ccOnException' helpers built on it.
  , ccNotificationChannel :: !(Maybe Channel)
  -- ^ Notification channel used for listening for incoming jobs.  Whenever the
  -- consumer receives a notification, it checks the database for any pending
  -- jobs (@'run_at <= NOW()'@) and runs them all. If set to 'Nothing', no
  -- listening is performed and 'ccNotificationTimeout' should be set to a
  -- positive number, otherwise no jobs would be ever run.
  -- 'ccNotificationChannel' and 'ccNotificationTimeout' can be combined. The
  -- consumer will check for pending jobs either when notification is received
  -- or no notification is received for 'ccNotificationTimeout' microseconds
  -- since the last check.
  --
  -- @NOTIFY@ only fires when the transaction that issued it commits, so
  -- enqueueing a job and notifying in the same transaction will never wake a
  -- consumer for a row it cannot yet see.
  , ccNotificationTimeout :: !Int
  -- ^ Timeout of checking for any pending jobs (@'run_at <= NOW()'@), in
  -- microseconds. The consumer checks the database for any pending jobs after
  -- 'ccNotificationTimeout' microseconds since the last check was performed,
  -- runs them until all pending jobs are processed and after that, the cycle
  -- repeats. Note that even if 'ccNotificationChannel' is 'Just', you need to
  -- set 'ccNotificationTimeout' to a reasonable number if the jobs you process
  -- may fail and are retried later, as there is no way to signal with a
  -- notification that a job will need to be performed e.g. in 5
  -- minutes. However, if 'ccNotificationChannel' is 'Just' and jobs are never
  -- retried, you can set it to -1, then listening will never timeout. Otherwise
  -- it needs to be a positive number.
  , ccMaxRunningJobs :: !Int
  -- ^ Maximum amount of jobs that can be processed in parallel by this
  -- consumer process. To scale beyond a single process, run multiple
  -- consumers against the same jobs table: reservation uses
  -- @SELECT … FOR UPDATE SKIP LOCKED@, so peers never block each other and
  -- each job is handed to exactly one consumer.
  , ccProcessJob :: !(job -> m Result)
  -- ^ Function that processes a job. It's recommended to process each job in a
  -- separate DB transaction, otherwise you'll have to remember to commit your
  -- changes to the database manually.
  , ccOnException :: !(SomeException -> job -> m Action)
  -- ^ Action taken if a job processing function throws an exception. No
  -- backoff schedule is imposed: inspect the job's @attempts@ column to
  -- compute whatever retry policy you want (linear, exponential, capped,
  -- give-up-after-N, etc.). For robustness it's best to ensure that this
  -- handler itself doesn't throw. If it does, the exception will be logged
  -- and the job in question postponed by a day.
  , ccJobLogData :: !(job -> [A.Pair])
  -- ^ Data to attach to each log message while processing a job.
  }

-- | Change the monad the consumer lives in.
hoistConsumer
  :: (forall r. m r -> n r)
  -> ConsumerConfig m idx job
  -> ConsumerConfig n idx job
hoistConsumer f ConsumerConfig {..} =
  ConsumerConfig
    { ccProcessJob = f . ccProcessJob
    , ccOnException = \ex -> f . ccOnException ex
    , ..
    }
