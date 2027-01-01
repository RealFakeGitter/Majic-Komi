package zed.rainxch.search.data.repository

import androidx.collection.LruCache
import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.parameter
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import zed.rainxch.core.data.cache.CacheManager
import zed.rainxch.core.data.cache.CacheManager.CacheTtl.SEARCH_RESULTS
import zed.rainxch.core.data.dto.GithubRepoSearchResponse
import zed.rainxch.core.data.mappers.toSummary
import zed.rainxch.core.data.network.BackendApiClient
import zed.rainxch.core.data.network.BackgroundRequest
import zed.rainxch.core.data.network.GatewayNetworkRunner
import zed.rainxch.core.data.network.GitHubClientProvider
import zed.rainxch.core.data.network.HttpStatusException
import zed.rainxch.core.data.network.executeRequest
import zed.rainxch.core.data.network.shouldFallbackToGithubOrRethrow
import zed.rainxch.core.data.scheduling.NetworkGateway
import zed.rainxch.core.data.scheduling.NetworkSource
import zed.rainxch.core.data.scheduling.NetworkTrafficClass
import zed.rainxch.core.domain.getPlatform
import zed.rainxch.core.domain.model.account.github.GithubRepoSummary
import zed.rainxch.core.domain.model.account.github.GithubUser
import zed.rainxch.core.domain.model.repository.DiscoveryPlatform
import zed.rainxch.core.domain.model.repository.PaginatedDiscoveryRepositories
import zed.rainxch.core.domain.model.repository.RepositoryReference
import zed.rainxch.core.domain.model.system.Platform
import zed.rainxch.core.domain.repository.RateLimitRepository
import zed.rainxch.core.domain.scheduling.TaskDemand
import zed.rainxch.domain.model.ExploreResult
import zed.rainxch.domain.model.ProgrammingLanguage
import zed.rainxch.domain.model.SearchSource
import zed.rainxch.domain.model.SortBy
import zed.rainxch.domain.model.SortOrder
import zed.rainxch.domain.repository.SearchRepository
import zed.rainxch.core.domain.model.error.RateLimitException
import zed.rainxch.search.data.utils.getOrNullIfNotFound
import zed.rainxch.search.data.utils.installerCandidates

@Suppress("LargeClass", "LongParameterList")
class SearchRepositoryImpl(
    private val clientProvider: GitHubClientProvider,
    private val backendApiClient: BackendApiClient,
    private val cacheManager: CacheManager,
    private val forgejoClientRegistry: zed.rainxch.core.data.network.ForgejoClientRegistry,
    private val tokenStore: zed.rainxch.core.data.data_source.TokenStore,
    gateway: NetworkGateway? = null,
    private val rateLimitRepository: RateLimitRepository? = null,
) : SearchRepository {
    private val httpClient: HttpClient get() = clientProvider.client

    companion object {
        private const val OWNER = "SearchRepository"
        private const val PER_PAGE = 100
        private const val BACKEND_PAGE_SIZE = 20
        private const val MAX_FALLBACK_CANDIDATES = 20
        private const val FALLBACK_STEPS_PER_PAGE = PER_PAGE / MAX_FALLBACK_CANDIDATES

    private fun searchCacheKey(
        query: String,
        platform: DiscoveryPlatform,
        language: ProgrammingLanguage,
        sortBy: SortBy,
        sortOrder: SortOrder,
        page: Int,
    ): String {
        val queryHash =
            query
                .trim()
                .lowercase()
                .hashCode()
                .toUInt()
                .toString(16)
        return "search:v2:$queryHash:${platform.name}:${language.name}:${sortBy.name}:${sortOrder.name}:page$page"
    }

    @Suppress("TooGenericExceptionCaught", "LongMethod", "CyclomaticComplexMethod")
    override fun searchRepositories(
        query: String,
        platform: DiscoveryPlatform,
        language: ProgrammingLanguage,
        sortBy: SortBy,
        sortOrder: SortOrder,
        page: Int,
        source: SearchSource,
    ): Flow<PaginatedDiscoveryRepositories> =
        channelFlow {
            val link = forgeSearchLink(query, source)
            val forgeHost = link?.source?.host ?: (source as? SearchSource.Forgejo)?.host
            if (forgeHost != null) {
                forgejoSearch(forgeHost, query, page, link, userInitiated = page == 1)
                return@channelFlow
            }

            val credentialGeneration = currentCredentialKey()
            val cacheKey =
                searchCacheKey(
                    query = query,
                    platform = platform,
                    language = language,
                    sortBy = sortBy,
                    sortOrder = sortOrder,
                    page = page,
                    credentialGeneration = credentialGeneration,
                )
            cacheMutex.withLock {
                searchCacheKeysByCredential
                    .getOrPut(credentialGeneration) { mutableSetOf() }
                    .add(cacheKey)
            }

            val cached = cacheManager.get<PaginatedDiscoveryRepositories>(cacheKey)
            if (cached != null) {
                send(cached)
                return@channelFlow
            }

            val privateMatches =
                if (page == 1 && query.isNotBlank()) {
                    searchPrivateRepos(query, platform, language, credentialGeneration)
                } else {
                    CheckedRepos(emptyList())
                }

            val backendResult = tryBackendSearch(query, platform, sortBy, page)
            if (backendResult == null) {
                try {
                    fallbackGithubSearch(
                        query = query,
                        platform = platform,
                        language = language,
                        sortBy = sortBy,
                        sortOrder = sortOrder,
                        page = page,
                        cacheKey = cacheKey,
                        privateMatches = privateMatches,
                        credentialGeneration = credentialGeneration,
                    )
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    // Throwing would cancel the collector before it takes the private matches already sent.
                    close(e)
                }
                return@channelFlow
            }

            if (query.isNotBlank()) {
                val githubResult =
                    try {
                        searchGithubDirect(query, platform, language, sortBy, sortOrder, page)
                    } catch (e: RateLimitException) {
                        null
                    }
                if (githubResult != null) {
                    if (githubResult.repos.isNotEmpty()) {
                        cacheManager.put(cacheKey, githubResult, SEARCH_RESULTS)
                    }
                    send(githubResult.prepend(privateMatches))
                    return@channelFlow
                }

                val backendFallback =
                    try {
                        tryBackendSearch(query, platform, sortBy, page)
                    } catch (e: RateLimitException) {
                        null
                    }
                val fallback =
                    backendFallback
                        ?: PaginatedDiscoveryRepositories(
                            repos = emptyList(),
                            hasMore = false,
                            nextPageIndex = page,
                        )
                send(fallback.prepend(privateMatches))
                return@channelFlow
            }

            val backendResult = tryBackendSearch(query, platform, sortBy, page)
            val needsGithubSupplement =
                backendResult == null || backendResult.repos.size < BACKEND_PAGE_SIZE

            if (!needsGithubSupplement) {
                cacheManager.put(cacheKey, backendResult, SEARCH_RESULTS)
                send(backendResult.prepend(privateMatches))
                return@channelFlow
            }

            val githubResult =
                try {
                    searchGithubDirect(query, platform, language, sortBy, sortOrder, page)
                } catch (e: RateLimitException) {
                    if (backendResult == null) throw e
                    null
                }

            val combined = combineResults(backendResult, githubResult, page)
            if (combined.repos.isNotEmpty()) {
                cacheManager.put(cacheKey, combined, SEARCH_RESULTS)
            }
            send(combined.prepend(privateMatches))
        }.flowOn(Dispatchers.IO)

    private fun combineResults(
        backendResult: PaginatedDiscoveryRepositories?,
        githubResult: PaginatedDiscoveryRepositories?,
        page: Int,
    ): PaginatedDiscoveryRepositories {
        if (backendResult == null) {
            return githubResult
                ?: PaginatedDiscoveryRepositories(
                    repos = emptyList(),
                    hasMore = false,
                    nextPageIndex = page,
                )
        }
        if (githubResult == null) return backendResult
        val seen = backendResult.repos.mapTo(mutableSetOf()) { it.id }
        val extras = githubResult.repos.filter { it.id !in seen }
        return PaginatedDiscoveryRepositories(
            repos = backendResult.repos + extras,
            hasMore = backendResult.hasMore || githubResult.hasMore,
            nextPageIndex = page + 1,
            totalCount =
                (backendResult.totalCount ?: backendResult.repos.size) +
                    (githubResult.totalCount ?: extras.size),
            passthroughAttempted = backendResult.passthroughAttempted,
        )
    }

    private suspend fun isSignedIn(): Boolean =
        try {
            tokenStore.currentToken()?.accessToken?.isNotBlank() == true
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            false
        }

    private suspend fun currentCredentialKey(): String {
        val token =
            try {
                tokenStore.currentToken()?.accessToken?.trim()
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                null
            }
        val key =
            if (token.isNullOrEmpty()) {
                "anon"
            } else {
                "auth:${token.hashCode().toUInt().toString(16)}"
            }
        val keysToInvalidate = mutableListOf<String>()
        cacheMutex.withLock {
            val previous = lastCredentialKey
            if (previous != null && previous != key) {
                releaseCheckCache.evictAll()
                loadedFallbackPage.evictAll()
                keysToInvalidate += searchCacheKeysByCredential.values.flatten()
                searchCacheKeysByCredential.clear()
            }
            lastCredentialKey = key
        }
        keysToInvalidate.forEach { staleKey -> cacheManager.invalidate(staleKey) }
        return key
    }

    @Suppress("ReturnCount")
    private suspend fun searchPrivateRepos(
        query: String,
        platform: DiscoveryPlatform,
        language: ProgrammingLanguage,
        credentialGeneration: String,
    ): CheckedRepos {
        if (!isSignedIn()) return CheckedRepos(emptyList())

        val safeQuery = query.trim().replace("\"", "")
        val q =
            buildString {
                append("\"$safeQuery\" in:name,description fork:true is:private")
                if (language != ProgrammingLanguage.All && language.queryValue != null) {
                    append(" language:${language.queryValue}")
                }
            }

        return try {
            val response =
                networkRunner
                    .runGithubResult(
                        owner = OWNER,
                        operationId = "search-private:$safeQuery",
                        source = NetworkSource.Search,
                        trafficClass = NetworkTrafficClass.InteractiveUi,
                        demand = TaskDemand.ForegroundNeeded,
                        userInitiated = true,
                        isSignedInOverride = true,
                    ) {
                        httpClient.executeRequest<GithubRepoSearchResponse> {
                        get("/search/repositories") {
                            parameter("q", q)
                            parameter("per_page", 20)
                        }
                        }
                    }.getOrNull() ?: return CheckedRepos(emptyList(), isComplete = false)

            response.items.filter { it.private }.map { it.toSummary() }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            CheckedRepos(emptyList(), isComplete = false)
    }
    }

    @Suppress("LongMethod")
    private suspend fun kotlinx.coroutines.channels.ProducerScope<PaginatedDiscoveryRepositories>.forgejoSearch(
        host: String,
        query: String,
        page: Int,
        link: RepositoryReference?,
        userInitiated: Boolean,
    ) {
        val client = forgejoClientRegistry.clientFor(host)
        val repos =
            if (link != null) {
                listOfNotNull(
                    networkRunner
                        .runForgejoResult(
                            host = host,
                            owner = OWNER,
                            operationId = "search-forgejo-link:$host:${link.owner}/${link.repo}",
                            source = NetworkSource.Search,
                            trafficClass = NetworkTrafficClass.InteractiveUi,
                            demand = TaskDemand.ForegroundNeeded,
                            userInitiated = userInitiated,
                        ) {
                            client.getRepository(link.owner, link.repo)
                        }.getOrNullIfNotFound(),
                )
            } else {
                networkRunner
                    .runForgejoResult(
                        host = host,
                        owner = OWNER,
                        operationId = "search-forgejo:$host:$page",
                        source = NetworkSource.Search,
                        trafficClass = NetworkTrafficClass.InteractiveUi,
                        demand = TaskDemand.ForegroundNeeded,
                        userInitiated = userInitiated,
                    ) {
                        client.searchRepositories(query = query, page = page, limit = PER_PAGE)
                    }.getOrThrow()
                    .data
            }
        val summaries =
            repos.map { repo ->
                GithubRepoSummary(
                    id =
                        zed.rainxch.core.domain.utils.RepoIdCodec
                            .encode(host, repo.id),
                    name = repo.name,
                    fullName = repo.fullName ?: "${repo.owner.login}/${repo.name}",
                    owner =
                        GithubUser(
                            id = repo.owner.id,
                            login = repo.owner.login,
                            avatarUrl = repo.owner.avatarUrl,
                            htmlUrl = repo.owner.htmlUrl,
                        ),
                    description = repo.description,
                    defaultBranch = repo.defaultBranch ?: "main",
                    htmlUrl = repo.htmlUrl,
                    stargazersCount = repo.starsCount,
                    forksCount = repo.forksCount,
                    language = repo.language,
                    topics = null,
                    releasesUrl = "${repo.htmlUrl}/releases",
                    updatedAt = repo.updatedAt ?: "",
                    isFork = false,
                    sourceHost = host,
                )
            }
        send(
            PaginatedDiscoveryRepositories(
                repos = summaries,
                hasMore = link == null && repos.size >= PER_PAGE,
                nextPageIndex = page + 1,
                totalCount = null,
                passthroughAttempted = link != null,
            ),
        )
    }

    @Suppress("LongMethod", "CyclomaticComplexMethod", "ReturnCount")
    private suspend fun tryBackendSearch(
        query: String,
        platform: DiscoveryPlatform,
        sortBy: SortBy,
        page: Int,
    ): PaginatedDiscoveryRepositories? {
        if (query.isBlank()) return null

        if (sortBy == SortBy.MostForks) return null

        val platformSlug =
            when (platform) {
                DiscoveryPlatform.Android -> "android"
                DiscoveryPlatform.Windows -> "windows"
                DiscoveryPlatform.Macos -> "macos"
                DiscoveryPlatform.Linux -> "linux"
                DiscoveryPlatform.Ios -> return null
                DiscoveryPlatform.All -> null
            }

        val sort =
            when (sortBy) {
                SortBy.MostStars -> "stars"
                SortBy.BestMatch -> "relevance"
                SortBy.RecentlyUpdated -> "updated"
                SortBy.RecentlyReleased -> "releases"
                SortBy.MostForks -> null
            }

        val signedIn = isSignedIn()
        val offset = (page - 1) * BACKEND_PAGE_SIZE
        val result =
            networkRunner.runBackendResult(
                owner = OWNER,
                operationId = "search-backend:$page",
                source = NetworkSource.Search,
                trafficClass = NetworkTrafficClass.InteractiveUi,
                demand = TaskDemand.ForegroundNeeded,
                userInitiated = page == 1,
                hasNextHop = signedIn,
            ) {
            backendApiClient.search(
                query = query,
                platform = platformSlug,
                sort = sort,
                limit = BACKEND_PAGE_SIZE,
                offset = offset,
            )
            }

        return result.fold(
            onSuccess = { searchResponse ->
                val repos = searchResponse.items.map { it.toSummary(platform) }
                val hasMore = offset + repos.size < searchResponse.totalHits
                PaginatedDiscoveryRepositories(
                    repos = repos,
                    hasMore = hasMore,
                    nextPageIndex = page + 1,
                    totalCount = searchResponse.totalHits,
                    passthroughAttempted = searchResponse.passthroughAttempted,
                )
            },
            onFailure = { e ->

                if (!shouldFallbackToGithubOrRethrow(e, signedIn)) {
                    throw e
                }
                null
            },
        )
    }

    private suspend fun searchGithubDirect(
        query: String,
        platform: DiscoveryPlatform,
        language: ProgrammingLanguage,
        sortBy: SortBy,
        sortOrder: SortOrder,
        page: Int,
    ): PaginatedDiscoveryRepositories? {
        val searchQuery = buildSearchQuery(query, language)
        val sort = sortBy.toGithubSortParam()
        val order = sortOrder.toGithubParam()

        return try {
                val response =
                httpClient
                    .executeRequest<GithubRepoSearchResponse> {
                        get("/search/repositories") {
                            parameter("q", searchQuery)
                            parameter("per_page", PER_PAGE)
                            parameter("page", page)
                            if (sort != null) {
                                parameter("sort", sort)
                                parameter("order", order)
                            }
                        }
                    }.getOrNull() ?: return null

            val total = response.totalCount
            PaginatedDiscoveryRepositories(
                repos = response.items.map { it.toSummary() },
                hasMore = (page * PER_PAGE) < total && response.items.isNotEmpty(),
                nextPageIndex = page + 1,
                totalCount = total,
                    )
                }.items.installerCandidates(known, MAX_GITHUB_CHECKS)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            null
        }
    }

    private fun buildSearchQuery(
        userQuery: String,
        language: ProgrammingLanguage,
    ): String {
        val clean = userQuery.trim()
        val q =
            if (clean.isBlank()) {
                "stars:>100"
            } else {
                clean
            }
        val common = " fork:true"

        val languageFilter =
            if (language != ProgrammingLanguage.All && language.queryValue != null) {
                " language:${language.queryValue}"
            } else {
                ""
            }

        return ("$q$common" + languageFilter).trim()
    }

    // Not complete when a repo got no answer: such a page must not be cached. The failure is set when most repos got none.
    private class CheckedRepos(
        val repos: List<GithubRepoSummary>,
        val isComplete: Boolean = true,
        val failure: Throwable? = null,
    )

    override suspend fun exploreFromGithub(
        query: String,
        platform: DiscoveryPlatform,
        page: Int,
    ): ExploreResult {
        val platformSlug = platform.toExplorePlatformSlug()

        val response =
            networkRunner
                .runBackendResult(
                    owner = OWNER,
                    operationId = "search-explore:$page",
                    source = NetworkSource.Search,
                    trafficClass = NetworkTrafficClass.InteractiveUi,
                    demand = TaskDemand.ForegroundNeeded,
                    userInitiated = page == 1,
                ) {
                    backendApiClient.searchExplore(
                    query = query,
                    platform = platformSlug,
                    page = page,
                    )
                }.getOrThrow()

        return ExploreResult(
            repos = response.items.map { it.toSummary() },
            page = response.page,
            hasMore = response.hasMore,
        )
    }
}
