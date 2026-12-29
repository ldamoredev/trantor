package dev.botta.trantor.core.scheduling

import com.github.kagkarlsson.scheduler.task.helper.*
import dev.botta.trantor.primitives.logging.getLogger
import dev.botta.trantor.primitives.serialization.JsonSerializer
import dev.botta.trantor.serialization.gson.GsonSerializer
import org.slf4j.MDC
import java.time.Duration
import javax.sql.DataSource
import com.github.kagkarlsson.scheduler.Scheduler as DbScheduler
import com.github.kagkarlsson.scheduler.serializer.GsonSerializer as SchedulerGsonSerializer

/**
 * A [Scheduler] on db-scheduler, which keeps the jobs in the `scheduled_tasks` table of [dataSource], so that only one
 * instance of the application runs each of them at a time.
 *
 * [stop] starts no more jobs and waits up to [shutdownMaxWait] for the ones in progress. Then it interrupts them, and
 * waits as much again for them to end. Whether it finished or was interrupted, a job that ends before the process does
 * is released for its next run. One that is cut with the process stays taken until db-scheduler gives it up as dead,
 * about 30 minutes later. The `timeoutSeconds` of [stop] is not used: db-scheduler takes its wait when it is built.
 */
class DefaultScheduler(
    private val dataSource: DataSource,
    private val jsonSerializer: JsonSerializer,
    private val shutdownMaxWait: Duration = Duration.ofSeconds(30),
): Scheduler {
    private val logger = getLogger()
    @Volatile
    private lateinit var scheduler: DbScheduler
    private val tasks = mutableListOf<RecurringTask<*>>()

    override fun add(job: ScheduledJob) {
        tasks.add(Tasks.recurring(job.name, job.schedule).execute { instance, context ->
            MDC.put("src", "scheduler")
            try {
                logger.info("Executing recurring job $job")
                job.execute()
                logger.info("Successfully executed recurring job $job")
            } finally {
                MDC.remove("src")
            }
        })
    }

    override fun start() {
        val gson = (jsonSerializer as? GsonSerializer)?.getGson()
        scheduler = DbScheduler
            .create(dataSource)
            .serializer(if (gson == null) SchedulerGsonSerializer() else SchedulerGsonSerializer(gson))
            .startTasks(tasks)
            .shutdownMaxWait(shutdownMaxWait)
            .build()
        scheduler.start()
    }

    override fun stop(timeoutSeconds: Int) {
        scheduler.stop()
    }
}
