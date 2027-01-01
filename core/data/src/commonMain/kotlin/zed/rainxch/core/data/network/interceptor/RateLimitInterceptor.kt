@file:Suppress("MatchingDeclarationName")

package zed.rainxch.core.data.network.interceptor

import co.touchlab.kermit.Logger
import io.ktor.client.HttpClient
import io.ktor.client.plugins.HttpClientPlugin
import io.ktor.client.statement.HttpReceivePipeline
import io.ktor.client.statement.request
import io.ktor.http.Headers
import io.ktor.util.AttributeKey
import kotlinx.coroutines.currentCoroutineContext
import zed.rainxch.core.data.network.BACKGROUND_HEADER
import zed.rainxch.core.data.network.BackgroundRequest
import zed.rainxch.core.domain.model.error.RateLimitException
import zed.rainxch.core.domain.model.error.RateLimitInfo
import zed.rainxch.core.domain.repository.RateLimitRepository
import io.ktor.client.plugins.api.createClientPlugin
import io.ktor.http.HttpHeaders

private const val HTTP_FORBIDDEN = 403
private const val HTTP_TOO_MANY_REQUESTS = 429
private const val GITHUB_API_HOST = "api.github.com"

class RateLimitInterceptorConfig {
        var rateLimitRepository: RateLimitRepository? = null
    }

val RateLimitInterceptor =
    createClientPlugin("RateLimitInterceptor", ::RateLimitInterceptorConfig) {
        val rateLimitRepository =
            requireNotNull(pluginConfig.rateLimitRepository) {
                        "RateLimitRepository must be provided"
        }

        override fun install(
            plugin: RateLimitInterceptor,
            scope: HttpClient,
        ) {
            scope.receivePipeline.intercept(HttpReceivePipeline.State) {
                val response = subject

                parseRateLimitFromHeaders(response.headers)?.let { rateLimitInfo ->
                    val isErrorResponse = response.status.value == 403 || response.status.value == 429
                    val isBackground =
                        currentCoroutineContext()[BackgroundRequest] != null ||
                            response.call.request.headers[BACKGROUND_HEADER] == "1"
                    plugin.rateLimitRepository.updateRateLimit(
                        rateLimitInfo = rateLimitInfo,
                        notifyExhausted = !isBackground && isErrorResponse && rateLimitInfo.isExhausted,
                    )
                if (isErrorResponse && rateLimitedError) {
                        throw RateLimitException(rateLimitInfo)
                    }
                }
            }
        }

@Suppress("ReturnCount", "TooGenericExceptionCaught")
internal fun parseRateLimitFromHeaders(
    headers: Headers,
    statusCode: Int = 200,
): RateLimitInfo? =
    try {
        val retryAfterHeader = headers[HttpHeaders.RetryAfter]?.trim()?.takeIf { it.isNotEmpty() }
        val retryAfterSeconds = retryAfterHeader?.toLongOrNull()
        val serverDateHeader = headers[HttpHeaders.Date]?.trim()?.takeIf { it.isNotEmpty() }
                val resource = headers["X-RateLimit-Resource"] ?: "core"
        val limit = headers["X-RateLimit-Limit"]?.toIntOrNull()
        val remaining = headers["X-RateLimit-Remaining"]?.toIntOrNull()
        val reset = headers["X-RateLimit-Reset"]?.toLongOrNull()

        val hasStandardQuota = limit != null && remaining != null && reset != null
        val isRateLimitedError =
            statusCode == HTTP_TOO_MANY_REQUESTS ||
                (statusCode == HTTP_FORBIDDEN && (remaining == 0 || retryAfterHeader != null))

        if (hasStandardQuota || isRateLimitedError) {
            RateLimitInfo(
                limit = limit ?: 0,
                remaining = remaining ?: 0,
                resetTimestamp = reset ?: 0L,
                resource = resource,
                retryAfterSeconds = retryAfterSeconds,
                serverDateHeader = serverDateHeader,
                retryAfterHeader = retryAfterHeader,
            )
        } else {
            null
        }
            } catch (e: Exception) {
                Logger.e(e) { "Failed to parse rate limit headers" }
                null
            }
