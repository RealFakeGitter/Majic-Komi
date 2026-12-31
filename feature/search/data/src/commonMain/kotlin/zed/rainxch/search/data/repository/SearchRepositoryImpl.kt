package zed.rainxch.search.data.repository

import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.parameter
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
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
import zed.rainxch.core.data.network.GitHubClientProvider
import zed.rainxch.core.data.network.executeRequest
import zed.rainxch.core.data.network.shouldFallbackToGithubOrRethrow
import zed.rainxch.core.domain.model.account.github.GithubRepoSummary
import zed.rainxch.core.domain.model.account.github.GithubUser
import zed.rainxch.core.domain.model.repository.DiscoveryPlatform
import zed.rainxch.core.domain.model.repository.PaginatedDiscoveryRepositories
import zed.rainxch.core.domain.model.repository.RepositoryReference
import zed.rainxch.core.domain.repository.RateLimitRepository
import zed.rainxch.core.domain.utils.isLinuxInstaller
import zed.rainxch.core.domain.utils.isWindowsInstaller
import zed.rainxch.domain.model.ExploreResult
import zed.rainxch.domain.model.ProgrammingLanguage
import zed.rainxch.domain.model.SearchSource
import zed.rainxch.domain.model.SortBy
import zed.rainxch.domain.model.SortOrder
import zed.rainxch.domain.repository.SearchRepository
import zed.rainxch.search.data.dto.AssetNetworkModel
import zed.rainxch.search.data.dto.GithubReleaseNetworkModel
import zed.rainxch.search.data.utils.LruCache
import zed.rainxch.search.data.utils.buildGithubSearchQuery
import zed.rainxch.search.data.utils.firstInstallablePage
import zed.rainxch.search.data.utils.getOrNullIfNotFound
import zed.rainxch.search.data.utils.installerCandidates
import zed.rainxch.search.data.utils.needsGithubHits
import zed.rainxch.search.data.utils.withGithubHits

class SearchRepositoryImpl(
    private val clientProvider: GitHubClientProvider,
    private val backendApiClient: BackendApiClient,
    private val cacheManager: CacheManager,
    private val forgejoClientRegistry: zed.rainxch.core.data.network.ForgejoClientRegistry,
    private val tokenStore: zed.rainxch.core.data.data_source.TokenStore,
    private val rateLimitRepository: RateLimitRepository,
) : SearchRepository {
    private val httpClient: HttpClient get() = clientProvider.client

    companion object {
        private const val PER_PAGE = 100
        private const val BACKEND_PAGE_SIZE = 20
        private const val RELEASES_PER_CHECK = 5
        private const val MAX_GITHUB_CHECKS = 10
        private const val GITHUB_HITS_PAGE_SIZE = BACKEND_PAGE_SIZE + MAX_GITHUB_CHECKS
        private const val GITHUB_HITS_TIMEOUT_MS = 4000L
        private const val BACKEND_CHECK_TIMEOUT_MS = 3000L
        private const val GITHUB_SEARCH_RESOURCE = "search"
    }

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

    @Suppress("TooGenericExceptionCaught")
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
                forgejoSearch(forgeHost, query, page, link)
                return@channelFlow
            }

            val cacheKey = searchCacheKey(query, platform, language, sortBy, sortOrder, page)

            val privateMatches =
                if (page == 1 && query.isNotBlank()) {
                    searchPrivateRepos(query, platform, language)
                } else {
                    emptyList()
                }

            val cached = cacheManager.get<PaginatedDiscoveryRepositories>(cacheKey)
            if (cached != null) {
                send(cached.prepend(privateMatches))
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

    private suspend fun searchPrivateRepos(
        query: String,
        platform: DiscoveryPlatform,
        language: ProgrammingLanguage,
    ): List<GithubRepoSummary> {
        if (!isSignedIn()) return emptyList()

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
                httpClient
                    .executeRequest<GithubRepoSearchResponse> {
                        get("/search/repositories") {
                            parameter("q", q)
                            parameter("per_page", 20)
                        }
                    }.getOrNull() ?: return emptyList()

            response.items.filter { it.private }.map { it.toSummary() }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            emptyList()
        }
    }

    private fun PaginatedDiscoveryRepositories.prepend(extra: List<GithubRepoSummary>): PaginatedDiscoveryRepositories {
        if (extra.isEmpty()) return this
        val existingIds = repos.mapTo(mutableSetOf()) { it.id }
        val deduped = extra.filter { it.id !in existingIds }
        if (deduped.isEmpty()) return this
        return copy(
            repos = deduped + repos,
            totalCount = totalCount?.plus(deduped.size),
        )
    }

    private suspend fun kotlinx.coroutines.channels.ProducerScope<PaginatedDiscoveryRepositories>.forgejoSearch(
        host: String,
        query: String,
        page: Int,
        link: RepositoryReference?,
    ) {
        val client = forgejoClientRegistry.clientFor(host)
        val repos =
            if (link != null) {
                listOfNotNull(client.getRepository(link.owner, link.repo).getOrNullIfNotFound())
            } else {
                client.searchRepositories(query = query, page = page, limit = PER_PAGE).getOrThrow().data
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
            backendApiClient.search(
                query = query,
                platform = platformSlug,
                sort = sort,
                limit = BACKEND_PAGE_SIZE,
                offset = offset,
            )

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
        } catch (e: RateLimitException) {
            throw e
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
                            null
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

    override suspend fun exploreFromGithub(
        query: String,
        platform: DiscoveryPlatform,
        page: Int,
    ): ExploreResult {
        val platformSlug =
            when (platform) {
                DiscoveryPlatform.Android -> "android"
                DiscoveryPlatform.Windows -> "windows"
                DiscoveryPlatform.Macos -> "macos"
                DiscoveryPlatform.Linux -> "linux"
                DiscoveryPlatform.Ios -> "ios"
                DiscoveryPlatform.All -> null
            }

        val response =
            backendApiClient
                .searchExplore(
                    query = query,
                    platform = platformSlug,
                    page = page,
                ).getOrThrow()

        return ExploreResult(
            repos = response.items.map { it.toSummary() },
            page = response.page,
            hasMore = response.hasMore,
        )
    }
}
