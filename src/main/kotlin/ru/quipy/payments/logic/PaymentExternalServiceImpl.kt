package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val semaphore = Semaphore(properties.parallelRequests)
    private val outgoingRequests = meterRegistry.counter("requests.outgoing")
    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val rateLimiter = SlidingWindowRateLimiter(rateLimitPerSec.toLong(), Duration.ofSeconds(1))

    private val retriesCounter = meterRegistry.counter("payment.retries", "service", serviceName, "accountName", accountName)

    private val deadlineDroppedInitial = meterRegistry.counter("payment.deadline.dropped", "service", serviceName, "accountName", accountName, "stage", "initial")
    private val deadlineDroppedRetry = meterRegistry.counter("payment.deadline.dropped", "service", serviceName, "accountName", accountName, "stage", "retry")

    private val retriesRecovered = meterRegistry.counter("payment.retries.outcome", "service", serviceName, "accountName", accountName, "outcome", "success")
    private val retriesExhausted = meterRegistry.counter("payment.retries.outcome", "service", serviceName, "accountName", accountName, "outcome", "failed")

    private val paymentDurationTimer = Timer.builder("payment.duration")
        .tags("service", serviceName, "accountName", accountName)
        .publishPercentiles(0.5, 0.75, 0.9, 0.95, 0.99)
        .publishPercentileHistogram()
        .register(meterRegistry)

    private val semaphoreWaitTimer = Timer.builder("payment.semaphore.wait")
        .tags("service", serviceName, "accountName", accountName)
        .register(meterRegistry)

    private val rateLimiterWaitTimer = Timer.builder("payment.ratelimiter.wait")
        .tags("service", serviceName, "accountName", accountName)
        .register(meterRegistry)

    private val backoffWaitTimer = Timer.builder("payment.backoff.wait")
        .tags("service", serviceName, "accountName", accountName)
        .register(meterRegistry)

    private val minProcessingTime = requestAverageProcessingTime.toMillis() / 2

    private val networkTimeout = Duration.ofSeconds(1)

    private val perCallTimeout = requestAverageProcessingTime.multipliedBy(4).plus(networkTimeout)

    private val rateLimitPollDelayMillis = maxOf(1L, Duration.ofSeconds(1).toMillis() / maxOf(1, rateLimitPerSec))

    private val cpuCount = Runtime.getRuntime().availableProcessors()

    private val paymentScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    private val dbDispatcher = Executors.newFixedThreadPool(
        cpuCount * 2,
        NamedThreadFactory("payment-db-$accountName")
    ).asCoroutineDispatcher()

    private val httpClient: HttpClient = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_2)
        .connectTimeout(networkTimeout)
        .executor(
            Executors.newFixedThreadPool(
                cpuCount,
                NamedThreadFactory("payment-http-nio-$accountName")
            )
        )
        .build()

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        if (now() + minProcessingTime > deadline) {
            logger.warn("[$accountName] Discarding payment $paymentId before first attempt: remaining time (${deadline - now()} ms) < required ($minProcessingTime ms)")
            deadlineDroppedInitial.increment()
            val transactionId = UUID.randomUUID()
            val discardedAt = now()
            paymentScope.launch(dbDispatcher) {
                paymentESService.update(paymentId) {
                    it.logSubmission(success = false, transactionId, discardedAt, Duration.ofMillis(discardedAt - paymentStartedAt))
                }
                paymentESService.update(paymentId) {
                    it.logProcessing(false, discardedAt, transactionId, reason = "Discarded: deadline will be exceeded")
                }
            }
            return
        }

        paymentScope.launch {
            doPerformPayment(paymentId, amount, paymentStartedAt, deadline)
        }
    }

    private suspend fun doPerformPayment(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        var needRetry = true
        var retryCount = 0

        while (needRetry) {
            needRetry = false

            if (now() + minProcessingTime > deadline) {
                logger.warn("[$accountName] Discarding payment $paymentId before attempt ${retryCount + 1}: remaining time (${deadline - now()} ms) < required ($minProcessingTime ms)")
                if (retryCount == 0) deadlineDroppedInitial.increment() else deadlineDroppedRetry.increment()
                retriesExhausted.increment()
                return
            }

            val transactionId = UUID.randomUUID()
            var callSucceeded = false

            val semStart = now()
            semaphore.acquire()
            var permitReleased = false
            try {
                semaphoreWaitTimer.record(now() - semStart, TimeUnit.MILLISECONDS)

                if (now() + minProcessingTime > deadline) {
                    logger.warn("[$accountName] Discarding payment $paymentId after semaphore: remaining time (${deadline - now()} ms) < required ($minProcessingTime ms)")
                    if (retryCount == 0) deadlineDroppedInitial.increment() else deadlineDroppedRetry.increment()
                    retriesExhausted.increment()
                    return
                }

                val submittedAt = now()
                withContext(dbDispatcher) {
                    paymentESService.update(paymentId) {
                        it.logSubmission(success = true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
                    }
                }

                val rlStart = now()
                while (!rateLimiter.tick()) {
                    if (now() + minProcessingTime > deadline) {
                        rateLimiterWaitTimer.record(now() - rlStart, TimeUnit.MILLISECONDS)
                        logger.warn("[$accountName] Discarding payment $paymentId waiting for rate limiter: remaining time (${deadline - now()} ms) < required ($minProcessingTime ms)")
                        if (retryCount == 0) deadlineDroppedInitial.increment() else deadlineDroppedRetry.increment()
                        retriesExhausted.increment()
                        return
                    }
                    delay(rateLimitPollDelayMillis)
                }
                rateLimiterWaitTimer.record(now() - rlStart, TimeUnit.MILLISECONDS)

                if (now() + minProcessingTime > deadline) {
                    logger.warn("[$accountName] Discarding payment $paymentId after rate limiter: remaining time (${deadline - now()} ms) < required ($minProcessingTime ms)")
                    if (retryCount == 0) deadlineDroppedInitial.increment() else deadlineDroppedRetry.increment()
                    retriesExhausted.increment()
                    return
                }

                outgoingRequests.increment()

                logger.info("[$accountName] Submit: $paymentId , txId: $transactionId (attempt ${retryCount + 1})")

                val request = HttpRequest.newBuilder()
                    .uri(URI.create("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount"))
                    .timeout(perCallTimeout.plus(networkTimeout))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build()

                val callStart = now()
                try {
                    val response = httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString()).await()
                    val processedAt = now()
                    paymentDurationTimer.record(Duration.ofMillis(processedAt - callStart))
                    semaphore.release()
                    permitReleased = true

                    val body = try {
                        mapper.readValue(response.body(), ExternalSysResponse::class.java)
                    } catch (e: Exception) {
                        logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.statusCode()}, reason: ${response.body()}")
                        ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
                    }

                    logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")

                    withContext(dbDispatcher) {
                        paymentESService.update(paymentId) {
                            it.logProcessing(body.result, processedAt, transactionId, reason = body.message)
                        }
                    }

                    callSucceeded = body.result
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    val processedAt = now()
                    paymentDurationTimer.record(Duration.ofMillis(processedAt - callStart))
                    if (!permitReleased) {
                        semaphore.release()
                        permitReleased = true
                    }

                    when (e) {
                        is HttpTimeoutException, is SocketTimeoutException, is InterruptedIOException -> {
                            logger.warn("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId: ${e.message}")
                            withContext(dbDispatcher) {
                                paymentESService.update(paymentId) {
                                    it.logProcessing(false, processedAt, transactionId, reason = "Request timeout: ${e.message}")
                                }
                            }
                        }

                        else -> {
                            logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
                            withContext(dbDispatcher) {
                                paymentESService.update(paymentId) {
                                    it.logProcessing(false, processedAt, transactionId, reason = e.message)
                                }
                            }
                        }
                    }
                }
            } finally {
                if (!permitReleased) {
                    semaphore.release()
                }
            }

            if (callSucceeded) {
                if (retryCount > 0) {
                    retriesRecovered.increment()
                }
            } else {
                retryCount++

                val backoffDelay = minOf(retryCount * Duration.ofSeconds(1).toMillis() / rateLimitPerSec, requestAverageProcessingTime.toMillis() / 3)
                val totalTimeNeeded = backoffDelay + minProcessingTime
                val maxRetries = (deadline - paymentStartedAt) / requestAverageProcessingTime.toMillis()

                if (retryCount >= maxRetries) {
                    logger.warn("[$accountName] Exhausted retries ($maxRetries) for payment $paymentId")
                    retriesExhausted.increment()
                    needRetry = false
                } else if (now() + totalTimeNeeded > deadline) {
                    logger.warn("[$accountName] Discarding retry for payment $paymentId: remaining time (${deadline - now()} ms) < required ($totalTimeNeeded ms)")
                    deadlineDroppedRetry.increment()
                    retriesExhausted.increment()
                    needRetry = false
                } else {
                    logger.info("[$accountName] Backing off for ${backoffDelay}ms before retry #$retryCount for payment $paymentId")
                    val backoffStart = now()
                    delay(backoffDelay)
                    backoffWaitTimer.record(now() - backoffStart, TimeUnit.MILLISECONDS)

                    if (now() + minProcessingTime > deadline) {
                        logger.warn("[$accountName] Discarding retry for payment $paymentId after backoff: deadline will be exceeded")
                        deadlineDroppedRetry.increment()
                        retriesExhausted.increment()
                        needRetry = false
                    } else {
                        retriesCounter.increment()
                        needRetry = true
                    }
                }
            }
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun rateLimitPerSec() = properties.rateLimitPerSec

    override fun parallelRequests() = properties.parallelRequests

    override fun averageProcessingTime(): Duration = properties.averageProcessingTime
}

public fun now() = System.currentTimeMillis()
