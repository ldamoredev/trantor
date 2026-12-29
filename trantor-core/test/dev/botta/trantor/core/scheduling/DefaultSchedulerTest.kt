@file:Suppress("ClassName")

package dev.botta.trantor.core.scheduling

import com.github.kagkarlsson.scheduler.task.schedule.FixedDelay
import dev.botta.trantor.serialization.gson.GsonSerializer
import org.assertj.core.api.Assertions.assertThat
import org.h2.jdbcx.JdbcDataSource
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.CompletableFuture.runAsync
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit.SECONDS

class DefaultSchedulerTest {
    @Nested
    inner class `stopping` {
        @Test
        fun `leaves no thread of its own running`() {
            val scheduler = scheduler()
            scheduler.start()
            val threads = schedulerThreads()

            scheduler.stop()

            assertThat(threads).isNotEmpty().allMatch { it.join(Duration.ofSeconds(1)) }
        }

        @Test
        fun `lets a job in progress finish`() {
            val job = BlockingJob()
            val scheduler = scheduler(job)
            scheduler.start()
            job.awaitStarted()

            val stopping = runAsync { scheduler.stop() }
            job.finish()
            stopping.get(5, SECONDS)

            assertThat(job.outcome).isEqualTo("finished")
        }

        @Test
        fun `interrupts a job that takes longer than it waits`() {
            val job = BlockingJob()
            val scheduler = scheduler(job, shutdownMaxWait = Duration.ofMillis(500))
            scheduler.start()
            job.awaitStarted()

            scheduler.stop()

            assertThat(job.outcome).isEqualTo("interrupted")
        }

        @Test
        fun `leaves a job it interrupted ready for the next instance`() {
            val job = BlockingJob()
            val scheduler = scheduler(job, shutdownMaxWait = Duration.ofMillis(500))
            scheduler.start()
            job.awaitStarted()

            scheduler.stop()

            assertThat(isPicked(job)).isFalse()
        }
    }

    @BeforeEach
    fun createTable() {
        execute(
            """
            CREATE TABLE scheduled_tasks (
                task_name            VARCHAR(100) NOT NULL,
                task_instance        VARCHAR(100) NOT NULL,
                task_data            BLOB,
                execution_time       TIMESTAMP WITH TIME ZONE NOT NULL,
                picked               BOOLEAN NOT NULL,
                picked_by            VARCHAR(50),
                last_success         TIMESTAMP WITH TIME ZONE,
                last_failure         TIMESTAMP WITH TIME ZONE,
                consecutive_failures INT,
                last_heartbeat       TIMESTAMP WITH TIME ZONE,
                version              BIGINT NOT NULL,
                priority             SMALLINT,
                PRIMARY KEY (task_name, task_instance)
            )
            """
        )
    }

    @AfterEach
    fun dropDatabase() {
        execute("SHUTDOWN")
    }

    private fun scheduler(job: ScheduledJob? = null, shutdownMaxWait: Duration = Duration.ofSeconds(5)) =
        DefaultScheduler(database, GsonSerializer(), shutdownMaxWait).also { if (job != null) it.add(job) }

    private fun schedulerThreads() =
        Thread.getAllStackTraces().keys.filter { it.isAlive && it.name.startsWith("db-scheduler") }

    private fun isPicked(job: ScheduledJob) = database.connection.use { connection ->
        val rows = connection.createStatement()
            .executeQuery("SELECT picked FROM scheduled_tasks WHERE task_name = '${job.name}'")
        rows.next()
        rows.getBoolean("picked")
    }

    private fun execute(sql: String) = database.connection.use { it.createStatement().execute(sql) }

    /** Runs as soon as the scheduler starts, and does not end until it is told to or interrupted. */
    private class BlockingJob: ScheduledJob {
        private val started = CountDownLatch(1)
        private val released = CountDownLatch(1)
        @Volatile
        var outcome: String? = null
            private set

        override val schedule = FixedDelay.ofHours(1)

        override fun execute() {
            started.countDown()
            try {
                released.await()
                outcome = "finished"
            } catch (e: InterruptedException) {
                outcome = "interrupted"
                throw e
            }
        }

        fun awaitStarted() = check(started.await(5, SECONDS)) { "The job did not start" }

        fun finish() = released.countDown()
    }

    // Kept in memory until SHUTDOWN, and not until its last connection closes
    private val database = JdbcDataSource().apply { setURL("jdbc:h2:mem:scheduler;DB_CLOSE_DELAY=-1") }
}
