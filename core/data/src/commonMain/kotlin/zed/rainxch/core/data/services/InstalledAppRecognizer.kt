package zed.rainxch.core.data.services

import co.touchlab.kermit.Logger
import eu.anifantakis.lib.ksafe.KSafe
import io.ktor.client.HttpClient
import io.ktor.client.call.body
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.parameter
import io.ktor.http.Headers
import io.ktor.http.isSuccess
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import zed.rainxch.core.data.data_source.TokenStore
import zed.rainxch.core.data.dto.GithubRepoNetworkModel
import zed.rainxch.core.data.dto.GithubRepoSearchResponse
import zed.rainxch.core.data.dto.ReleaseNetwork
import zed.rainxch.core.data.local.db.dao.ExternalLinkDao
import zed.rainxch.core.data.mappers.toReleaseWindow
import zed.rainxch.core.data.mappers.toSummary
import zed.rainxch.core.data.network.BackgroundRequest
import zed.rainxch.core.data.network.GitHubClientProvider
import zed.rainxch.core.data.secure.safeGet
import zed.rainxch.core.data.secure.safePut
import zed.rainxch.core.domain.model.account.github.GithubAsset
import zed.rainxch.core.domain.model.account.github.GithubRelease
import zed.rainxch.core.domain.model.account.github.GithubRepoSummary
import zed.rainxch.core.domain.model.error.RateLimitException
import zed.rainxch.core.domain.model.error.RateLimitInfo
import zed.rainxch.core.domain.model.installation.DeviceApp
import zed.rainxch.core.domain.model.installation.InstallSource
import zed.rainxch.core.domain.model.installation.InstalledApp
import zed.rainxch.core.domain.model.installation.SystemPackageInfo
import zed.rainxch.core.domain.network.Downloader
import zed.rainxch.core.domain.repository.InstalledAppsRepository
import zed.rainxch.core.domain.repository.RateLimitRepository
import zed.rainxch.core.domain.system.ApkInspector
import zed.rainxch.core.domain.system.ExternalLinkState
import zed.rainxch.core.domain.system.InstalledRepoMatcher
import zed.rainxch.core.domain.system.Installer
import zed.rainxch.core.domain.system.PackageMonitor
import zed.rainxch.core.domain.utils.AssetSelector
import zed.rainxch.core.domain.utils.AssetVariant
import zed.rainxch.core.domain.utils.VersionMath
import kotlin.time.Clock

class InstalledAppRecognizer(
    private val packageMonitor: PackageMonitor,
    private val clientProvider: GitHubClientProvider,
    private val rateLimitRepository: RateLimitRepository,
    private val tokenStore: TokenStore,
    private val installer: Installer,
    private val downloader: Downloader,
    private val apkInspector: ApkInspector,
    private val installedAppsRepository: InstalledAppsRepository,
    private val externalLinkDao: ExternalLinkDao,
    private val ksafe: KSafe,
) : InstalledRepoMatcher {
    private val mutex = Mutex()
    private val matchScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val reactiveAttempted = mutableSetOf<String>()
    private val httpClient: HttpClient get() = clientProvider.client

    @Volatile
    private var lastSearchAt = 0L

    private var coreRemaining: Int? = null
    private var coreResetAt: Long = 0L
    private var searchRemaining: Int? = null
    private var searchResetAt: Long = 0L

    private sealed interface Outcome {
        data object Recognized : Outcome

        data object DefinitiveNoMatch : Outcome

        data object Transient : Outcome
    }

    private sealed interface RepoOutcome {
        data object Matched : RepoOutcome

        data object NotMatching : RepoOutcome

        data object Transient : RepoOutcome
    }

    private class CoreBudgetExhausted : Exception()

    suspend fun recognizeInstalledApps() {
        if (!packageMonitor.canEnumerateInstalledPackages()) return
        var selected: List<DeviceApp> = emptyList()
        var trackedCount = 0
        var now = 0L
        mutex.withLock {
            if (rateLimitRepository.isCurrentlyLimited()) return
            syncBudgetFromRepository()
            now = nowMillis()
            val trackedApps = installedAppsRepository.getAllInstalledApps().first()
            trackedCount = trackedApps.size
            val tracked = trackedApps.mapTo(mutableSetOf()) { it.packageName }
            val trustedFingerprints =
                trackedApps
                    .mapNotNull {
                        it.signingFingerprint
                            ?.trim()
                            ?.lowercase()
                            ?.takeIf(String::isNotEmpty)
                    }.toSet()
            val installedFingerprints =
                if (trustedFingerprints.isEmpty()) {
                    emptyMap()
                } else {
                    packageMonitor.getInstalledSigningFingerprints()
                }
            val apps = mutableListOf<DeviceApp>()
            val installed =
                packageMonitor
                    .getAllInstalledApps()
                    .sortedWith(
                        compareBy<DeviceApp> {
                            candidatePriority(it, installedFingerprints[it.packageName], trustedFingerprints)
                        }.thenBy { it.appName.lowercase() },
                    )
            for (app in installed) {
                if (apps.size >= MAX_APPS_PER_RUN) break
                if (app.packageName in tracked) continue
                if (!appLabelIsUseful(app)) continue
                if (!decisionAllows(app.packageName, now)) continue
                if (!shouldAttempt(app, now)) continue
                apps.add(app)
            }
            selected = apps
        }
        Logger.i { "Installed app recognizer: ${selected.size} candidate app(s), $trackedCount tracked" }
        runBatch(selected, now)
    }

    override fun matchReposAsync(repos: List<GithubRepoSummary>) {
        if (repos.isEmpty() || !packageMonitor.canEnumerateInstalledPackages()) return
        matchScope.launch(BackgroundRequest()) {
            mutex.withLock {
                if (rateLimitRepository.isCurrentlyLimited()) return@withLock
                syncBudgetFromRepository()
                val now = nowMillis()
                val tracked =
                    installedAppsRepository
                        .getAllInstalledApps()
                        .first()
                        .mapTo(mutableSetOf()) { it.packageName }
                val untracked =
                    packageMonitor
                        .getAllInstalledApps()
                        .filter {
                            it.packageName !in tracked &&
                                appLabelIsUseful(it) &&
                                decisionAllows(it.packageName, now)
                        }
                if (untracked.isEmpty()) return@withLock
                val deviceArch = installer.detectSystemArchitecture()
                repoLoop@ for (repo in repos) {
                    val candidates = untracked.filter { labelMatchesRepo(it.appName, repo) }
                    for (app in candidates) {
                        if (rateLimitRepository.isCurrentlyLimited()) break@repoLoop
                        val key = "${repo.id}:${app.packageName}"
                        if (!reactiveAttempted.add(key)) continue
                        val outcome =
                            try {
                                recognizeWithRepo(app, repo, deviceArch, now)
                            } catch (e: CancellationException) {
                                reactiveAttempted.remove(key)
                                throw e
                            } catch (_: CoreBudgetExhausted) {
                                reactiveAttempted.remove(key)
                                Logger.i { "Installed app recognizer paused: core API quota reserve reached" }
                                break@repoLoop
                            } catch (e: RateLimitException) {
                                reactiveAttempted.remove(key)
                                Logger.w { "Installed app recognizer stopped on rate limit: ${e.message}" }
                                break@repoLoop
                            } catch (t: Throwable) {
                                reactiveAttempted.remove(key)
                                Logger.w(t) { "Installed app recognition failed for ${app.packageName}: ${t.message}" }
                                Outcome.Transient
                            }
                        when (outcome) {
                            Outcome.Recognized -> {
                                Logger.i {
                                    "Installed app recognizer linked ${app.packageName} (${app.appName}) from ${repo.fullName}"
                                }
                            }

                            Outcome.DefinitiveNoMatch -> {
                                markAttempt(app, now)
                            }

                            Outcome.Transient -> {
                                reactiveAttempted.remove(key)
                                break@repoLoop
                            }
                        }
                    }
                }
            }
        }
    }

    private suspend fun recognizeWithRepo(
        app: DeviceApp,
        repo: GithubRepoSummary,
        deviceArch: zed.rainxch.core.domain.model.system.SystemArchitecture,
        now: Long,
    ): Outcome {
        if (installedAppsRepository.getAppByPackage(app.packageName) != null) return Outcome.DefinitiveNoMatch
        val moduleInfo =
            try {
                packageMonitor.getInstalledPackageInfo(app.packageName)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Throwable) {
                null
            } ?: return Outcome.DefinitiveNoMatch
        val deviceFingerprint =
            moduleInfo.signingFingerprint?.takeIf { it.isNotBlank() }
                ?: app.signingFingerprint?.takeIf { it.isNotBlank() }
                ?: return Outcome.DefinitiveNoMatch
        return when (tryRepo(app, moduleInfo, deviceFingerprint, deviceArch, repo, now)) {
            RepoOutcome.Matched -> Outcome.Recognized
            RepoOutcome.NotMatching -> Outcome.DefinitiveNoMatch
            RepoOutcome.Transient -> Outcome.Transient
        }
    }

    suspend fun recognizePackage(packageName: String) {
        if (!packageMonitor.canEnumerateInstalledPackages()) return
        var selected: DeviceApp? = null
        var now = 0L
        mutex.withLock {
            if (rateLimitRepository.isCurrentlyLimited()) return
            syncBudgetFromRepository()
            if (installedAppsRepository.getAppByPackage(packageName) != null) return
            now = nowMillis()
            if (!decisionAllows(packageName, now)) return
            val app =
                packageMonitor
                    .getAllInstalledApps()
                    .firstOrNull { it.packageName == packageName }
                    ?: return
            if (appLabelIsUseful(app) && shouldAttempt(app, now)) {
                selected = app
            }
        }
        val app = selected ?: return
        runBatch(listOf(app), now)
    }

    private suspend fun runBatch(
        apps: List<DeviceApp>,
        now: Long,
    ) {
        for (app in apps) {
            var outcome: Outcome? = null
            var pause = false
            mutex.withLock {
                if (rateLimitRepository.isCurrentlyLimited()) {
                    pause = true
                    return@withLock
                }
                outcome =
                    try {
                        recognizeOne(app, now)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: CoreBudgetExhausted) {
                        Logger.i { "Installed app recognizer paused: core API quota reserve reached" }
                        pause = true
                        null
                    } catch (e: RateLimitException) {
                        Logger.w { "Installed app recognizer stopped on rate limit: ${e.message}" }
                        pause = true
                        null
                    } catch (t: Throwable) {
                        Logger.w(t) { "Installed app recognition failed for ${app.packageName}: ${t.message}" }
                        Outcome.Transient
                    }
                if (outcome == Outcome.DefinitiveNoMatch) {
                    Logger.d { "Installed app recognizer no match for ${app.packageName} (${app.appName})" }
                    markAttempt(app, now)
                }
            }
            when (outcome) {
                Outcome.Recognized -> {
                    Logger.i { "Installed app recognizer linked ${app.packageName} (${app.appName})" }
                }

                Outcome.DefinitiveNoMatch, Outcome.Transient, null -> {
                }
            }
            if (pause || outcome == Outcome.Transient) break
        }
    }

    private suspend fun recognizeOne(
        app: DeviceApp,
        now: Long,
    ): Outcome {
        if (installedAppsRepository.getAppByPackage(app.packageName) != null) return Outcome.DefinitiveNoMatch
        val moduleInfo =
            try {
                packageMonitor.getInstalledPackageInfo(app.packageName)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Throwable) {
                null
            } ?: return Outcome.DefinitiveNoMatch
        val deviceFingerprint =
            moduleInfo.signingFingerprint?.takeIf { it.isNotBlank() }
                ?: app.signingFingerprint?.takeIf { it.isNotBlank() }
                ?: return Outcome.DefinitiveNoMatch
        val queries = buildQueries(app.appName)
        if (queries.isEmpty()) return Outcome.DefinitiveNoMatch
        val deviceArch = installer.detectSystemArchitecture()
        val triedRepos = mutableSetOf<String>()

        for ((queryIndex, query) in queries.withIndex()) {
            val repos =
                try {
                    searchRepos(query)
                } catch (e: RateLimitException) {
                    throw e
                } catch (e: CancellationException) {
                    throw e
                } catch (t: Throwable) {
                    Logger.w(t) { "Installed app recognizer search failed for '${app.packageName}' query '$query'" }
                    return Outcome.Transient
                }
            val maxForQuery = if (queryIndex == 0) MAX_REPOS_FIRST_QUERY else MAX_REPOS_FALLBACK_QUERY
            val ranked = rankCandidates(app.appName, repos, allowUntexted = queryIndex == 0)
            var triedThisQuery = 0
            for (repo in ranked) {
                if (triedThisQuery >= maxForQuery) break
                val fullName = "${repo.owner.login}/${repo.name}"
                if (!triedRepos.add(fullName)) continue
                triedThisQuery++
                val repoOutcome =
                    try {
                        tryRepo(app, moduleInfo, deviceFingerprint, deviceArch, repo.toSummary(), now)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: CoreBudgetExhausted) {
                        throw CoreBudgetExhausted()
                    } catch (e: RateLimitException) {
                        throw e
                    } catch (t: Throwable) {
                        Logger.w(t) { "Installed app recognizer repo probe failed for $fullName: ${t.message}" }
                        RepoOutcome.Transient
                    }
                when (repoOutcome) {
                    RepoOutcome.Matched -> return Outcome.Recognized
                    RepoOutcome.Transient -> return Outcome.Transient
                    RepoOutcome.NotMatching -> Unit
                }
            }
            if (isRecognized(app.packageName)) return Outcome.Recognized
        }
        return Outcome.DefinitiveNoMatch
    }

    private suspend fun isRecognized(packageName: String): Boolean = installedAppsRepository.getAppByPackage(packageName) != null

    private suspend fun tryRepo(
        app: DeviceApp,
        moduleInfo: SystemPackageInfo,
        deviceFingerprint: String,
        deviceArch: zed.rainxch.core.domain.model.system.SystemArchitecture,
        repo: GithubRepoSummary,
        now: Long,
    ): RepoOutcome {
        if (!canSpendCoreRequest()) throw CoreBudgetExhausted()
        val response =
            try {
                httpClient.get("/repos/${repo.owner.login}/${repo.name}/releases") {
                    header("Accept", "application/vnd.github.v3+json")
                    parameter("per_page", RELEASES_PAGE_SIZE)
                }
            } catch (e: RateLimitException) {
                noteRateLimitExhausted(e.rateLimitInfo)
                throw e
            }
        noteRateLimit(response.headers, fallbackResource = "core")
        if (response.status.value == 403 || response.status.value == 429) {
            Logger.w { "Release lookup throttled for ${repo.fullName} (HTTP ${response.status.value})" }
            return RepoOutcome.Transient
        }
        if (!response.status.isSuccess()) {
            Logger.d { "Release lookup failed for ${repo.fullName} (HTTP ${response.status.value})" }
            return RepoOutcome.NotMatching
        }
        val releaseNetworks: List<ReleaseNetwork> = response.body()
        val releases = releaseNetworks.toReleaseWindow(includePreReleases = false)
        val candidateReleases =
            releases
                .filter { release ->
                    release.assets.any { it.name.endsWith(".apk", ignoreCase = true) }
                }.take(MAX_RELEASES_PER_REPO)
        if (candidateReleases.isEmpty()) return RepoOutcome.NotMatching

        for (release in candidateReleases) {
            val apkAssets = release.assets.filter { it.name.endsWith(".apk", ignoreCase = true) }
            val orderedAssets =
                apkAssets
                    .filter { it.size in 1..MAX_ASSET_BYTES }
                    .sortedWith(AssetSelector.comparator(deviceArch, listOf("apk")))
                    .take(MAX_ASSETS_PER_RELEASE)
            for (asset in orderedAssets) {
                val fileName = "komi-recognize-${asset.id}.apk"
                val path =
                    try {
                        withTimeoutOrNull(DOWNLOAD_TIMEOUT_MS) {
                            downloader.saveToFile(asset.downloadUrl, fileName)
                        }
                    } catch (e: CancellationException) {
                        throw e
                    } catch (t: Throwable) {
                        Logger.w(t) { "Installed app recognizer download failed for ${asset.name}: ${t.message}" }
                        discardPartial(fileName)
                        return RepoOutcome.Transient
                    }
                if (path == null) {
                    discardPartial(fileName)
                    return RepoOutcome.Transient
                }
                val inspection =
                    try {
                        apkInspector.inspectFile(path)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Throwable) {
                        null
                    } finally {
                        deleteDownloaded(fileName)
                    } ?: continue
                if (inspection.packageName != app.packageName) continue
                val assetFingerprint = inspection.signingFingerprint?.takeIf { it.isNotBlank() } ?: continue
                if (!assetFingerprint.equals(deviceFingerprint, ignoreCase = true)) continue
                if (installedAppsRepository.getAppByPackage(app.packageName) != null) return RepoOutcome.NotMatching
                saveRecognizedApp(
                    app = app,
                    moduleInfo = moduleInfo,
                    deviceFingerprint = deviceFingerprint,
                    deviceArch = deviceArch,
                    summary = repo,
                    release = release,
                    asset = asset,
                    apkAssets = apkAssets,
                    releases = releases,
                    now = now,
                )
                return RepoOutcome.Matched
            }
        }
        return RepoOutcome.NotMatching
    }

    private suspend fun saveRecognizedApp(
        app: DeviceApp,
        moduleInfo: SystemPackageInfo,
        deviceFingerprint: String,
        deviceArch: zed.rainxch.core.domain.model.system.SystemArchitecture,
        summary: GithubRepoSummary,
        release: GithubRelease,
        asset: GithubAsset,
        apkAssets: List<GithubAsset>,
        releases: List<GithubRelease>,
        now: Long,
    ) {
        val latestTag = release.tagName
        val installedVersionName =
            moduleInfo.versionName.takeIf {
                it.isNotBlank() && it != SystemPackageInfo.UNKNOWN_VERSION_NAME
            }
        val reconcilable = VersionMath.versionsReconcilable(installedVersionName, latestTag)
        val installedTag = if (reconcilable) installedVersionName ?: latestTag else latestTag
        val updateAvailable =
            if (reconcilable) {
                VersionMath.isVersionNewer(latestTag, installedTag)
            } else {
                !VersionMath.isExactSameVersion(latestTag, installedTag)
            }
        val installedIsLatest = !updateAvailable && VersionMath.isExactSameVersion(latestTag, installedTag)
        val fingerprint =
            AssetVariant.fingerprintFromPickedAsset(
                pickedAssetName = asset.name,
                siblingAssetCount = apkAssets.size,
                releaseTag = latestTag,
            )
        val serializedTokens = fingerprint?.tokens?.let(AssetVariant::serializeTokens)
        val pickedIndex = apkAssets.indexOfFirst { it.id == asset.id }.takeIf { it >= 0 }
        val row =
            InstalledApp(
                packageName = app.packageName,
                repoId = summary.id,
                repoName = summary.name,
                repoOwner = summary.owner.login,
                repoOwnerAvatarUrl = summary.owner.avatarUrl,
                repoDescription = summary.description,
                primaryLanguage = summary.language,
                repoUrl = summary.htmlUrl,
                installedVersion = installedTag,
                installedAssetName = asset.name,
                installedAssetUrl = asset.downloadUrl,
                latestVersion = latestTag,
                latestAssetName = null,
                latestAssetUrl = null,
                latestAssetSize = null,
                appName = app.appName.takeIf { it.isNotBlank() } ?: summary.name,
                installSource = InstallSource.EXTERNAL,
                installedAt = now,
                lastCheckedAt = now,
                lastUpdatedAt = now,
                isUpdateAvailable = updateAvailable,
                signingFingerprint = deviceFingerprint,
                updateCheckEnabled = true,
                releaseNotes = "",
                systemArchitecture = deviceArch.name,
                fileExtension = asset.name.substringAfterLast('.', ""),
                isPendingInstall = false,
                installedVersionName = moduleInfo.versionName,
                installedVersionCode = moduleInfo.versionCode,
                installedReleaseId = release.id.takeIf { installedIsLatest },
                installedAssetId = asset.id.takeIf { installedIsLatest },
                installedAssetDigest = asset.digest.takeIf { installedIsLatest },
                installedReleasePublishedAt = release.publishedAt,
                preferredAssetVariant = fingerprint?.variant,
                preferredAssetTokens = serializedTokens,
                assetGlobPattern = fingerprint?.glob,
                pickedAssetIndex = pickedIndex,
                pickedAssetSiblingCount = apkAssets.size.takeIf { it > 0 },
                sourceHost = null,
            )
        installedAppsRepository.saveInstalledApp(row)
        runCatching {
            installedAppsRepository.checkForUpdatesWithReleases(app.packageName, releases)
        }.onFailure { error ->
            if (error is CancellationException) throw error
            Logger.w(error) { "Post-recognition update refresh failed for ${app.packageName}" }
        }
        Logger.i {
            "Installed app recognized: ${app.packageName} -> ${summary.fullName} " +
                "(installed=$installedVersionName, latest=$latestTag, update=$updateAvailable)"
        }
    }

    private suspend fun searchRepos(query: String): List<GithubRepoNetworkModel> {
        var attempt = 0
        while (true) {
            attempt++
            awaitSearchBudget()
            throttleSearch()
            val response =
                try {
                    httpClient.get("/search/repositories") {
                        parameter("q", query)
                        parameter("per_page", SEARCH_PAGE_SIZE)
                    }
                } catch (e: RateLimitException) {
                    noteRateLimitExhausted(e.rateLimitInfo)
                    if (e.rateLimitInfo.resource == "search" && attempt < MAX_SEARCH_ATTEMPTS) continue
                    throw e
                }
            val limitInfo = rateLimitInfoFromSearchHeaders(response.headers)
            noteRateLimit(response.headers, fallbackResource = "search")
            if (response.status.value == 403 || response.status.value == 429) {
                if (limitInfo != null) noteRateLimitExhausted(limitInfo)
                if (attempt < MAX_SEARCH_ATTEMPTS && limitInfo?.resource == "search") continue
                throw RateLimitException(
                    limitInfo ?: RateLimitInfo(
                        limit = response.headers["X-RateLimit-Limit"]?.toIntOrNull() ?: 0,
                        remaining = 0,
                        resetTimestamp =
                            response.headers["X-RateLimit-Reset"]?.toLongOrNull()
                                ?: (nowMillis() / 1000L + 60L),
                        resource = "search",
                    ),
                )
            }
            if (!response.status.isSuccess()) {
                throw IllegalStateException("Search failed with HTTP ${response.status.value}")
            }
            return response.body<GithubRepoSearchResponse>().items
        }
    }

    private fun rateLimitInfoFromSearchHeaders(headers: Headers): RateLimitInfo? {
        val remaining = headers["X-RateLimit-Remaining"]?.toIntOrNull() ?: return null
        val reset = headers["X-RateLimit-Reset"]?.toLongOrNull() ?: return null
        return RateLimitInfo(
            limit = headers["X-RateLimit-Limit"]?.toIntOrNull() ?: 0,
            remaining = remaining,
            resetTimestamp = reset,
            resource = headers["X-RateLimit-Resource"] ?: "search",
        )
    }

    private suspend fun awaitSearchBudget() {
        while (true) {
            currentCoroutineContext().ensureActive()
            val nowSec = nowMillis() / 1000L
            val remaining = searchRemaining
            val resetAt = searchResetAt
            if (remaining == null || resetAt in 1..nowSec) {
                if (remaining != null) {
                    searchRemaining = null
                    searchResetAt = 0L
                }
                return
            }
            if (remaining > SEARCH_QUOTA_RESERVE) return
            val waitMs = (resetAt - nowSec) * 1000L + 1_000L
            if (waitMs > MAX_SEARCH_WAIT_MS) throw CoreBudgetExhausted()
            Logger.i { "Installed app recognizer waiting ${waitMs}ms for search quota reset" }
            delay(waitMs)
            searchRemaining = null
            searchResetAt = 0L
        }
    }

    private suspend fun throttleSearch() {
        val spacing = searchSpacingMs()
        val last = lastSearchAt
        if (last != 0L) {
            val remaining = spacing - (nowMillis() - last)
            if (remaining > 0) delay(remaining)
        }
        lastSearchAt = nowMillis()
    }

    private suspend fun searchSpacingMs(): Long =
        try {
            if (tokenStore.currentToken()?.accessToken?.isNotBlank() == true) {
                SIGNED_IN_SEARCH_SPACING_MS
            } else {
                ANONYMOUS_SEARCH_SPACING_MS
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Throwable) {
            ANONYMOUS_SEARCH_SPACING_MS
        }

    private fun syncBudgetFromRepository() {
        val info = rateLimitRepository.getCurrentRateLimit() ?: return
        applyRateLimitInfo(info)
    }

    private fun applyRateLimitInfo(info: RateLimitInfo) {
        val nowSec = nowMillis() / 1000L
        if (info.resetTimestamp in 1..nowSec) return
        when (info.resource) {
            "core" -> {
                coreRemaining = info.remaining
                coreResetAt = info.resetTimestamp
            }

            "search" -> {
                searchRemaining = info.remaining
                searchResetAt = info.resetTimestamp
            }
        }
    }

    private fun noteRateLimitExhausted(info: RateLimitInfo) {
        when (info.resource) {
            "core" -> {
                coreRemaining = 0
                coreResetAt = info.resetTimestamp
            }

            "search" -> {
                searchRemaining = 0
                searchResetAt = info.resetTimestamp
            }
        }
    }

    private fun noteRateLimit(
        headers: Headers,
        fallbackResource: String,
    ) {
        val remaining = headers["X-RateLimit-Remaining"]?.toIntOrNull() ?: return
        val reset = headers["X-RateLimit-Reset"]?.toLongOrNull() ?: 0L
        val resource = headers["X-RateLimit-Resource"] ?: fallbackResource
        when (resource) {
            "core" -> {
                coreRemaining = remaining
                coreResetAt = reset
            }

            "search" -> {
                searchRemaining = remaining
                searchResetAt = reset
            }
        }
    }

    private fun canSpendCoreRequest(): Boolean {
        val nowSec = nowMillis() / 1000L
        if (coreResetAt > 0L && nowSec >= coreResetAt) {
            coreRemaining = null
            coreResetAt = 0L
        }
        val remaining = coreRemaining ?: return true
        return remaining > CORE_QUOTA_RESERVE
    }

    private fun buildQueries(label: String): List<String> {
        val cleaned =
            label
                .replace(Regex("[^\\p{L}\\p{N} ._]"), " ")
                .replace(Regex("\\s+"), " ")
                .trim()
        if (cleaned.isEmpty()) return emptyList()
        val queries = mutableListOf("$cleaned fork:true", "$cleaned android fork:true")
        val compact = cleaned.filter { it.isLetterOrDigit() }
        if (compact.length >= 3 && cleaned.any { !it.isLetterOrDigit() }) {
            queries.add("$compact in:name fork:true")
        }
        return queries.distinct()
    }

    private fun rankCandidates(
        label: String,
        repos: List<GithubRepoNetworkModel>,
        allowUntexted: Boolean,
    ): List<GithubRepoNetworkModel> {
        val labelNorm = normalizeName(label)
        val tokens = labelTokens(label)

        data class Ranked(
            val repo: GithubRepoNetworkModel,
            val index: Int,
            val exactName: Boolean,
            val nearName: Boolean,
            val tokenHits: Int,
            val labelInText: Boolean,
        )
        val ranked =
            repos.mapIndexed { index, repo ->
                val nameNorm = normalizeName(repo.name)
                val text = normalizeText("${repo.name} ${repo.owner.login} ${repo.description.orEmpty()}")
                val exact = labelNorm.isNotEmpty() && nameNorm == labelNorm
                val near =
                    labelNorm.isNotEmpty() &&
                        (nameNorm.startsWith(labelNorm) || labelNorm.startsWith(nameNorm))
                val hits = tokens.count { it in text }
                val inText = text.contains(labelNorm) || nameNorm.contains(labelNorm)
                Ranked(repo, index, exact, near, hits, inText)
            }
        val matching = ranked.filter { it.exactName || it.nearName || it.tokenHits > 0 || it.labelInText }
        val chosen = matching.ifEmpty { if (allowUntexted) ranked.take(MAX_UNTEXTED_CANDIDATES) else emptyList() }
        return chosen
            .sortedWith(
                compareBy<Ranked> { if (it.exactName) 0 else 1 }
                    .thenBy { if (it.nearName) 0 else 1 }
                    .thenByDescending { it.tokenHits }
                    .thenByDescending { if (it.labelInText) 1 else 0 }
                    .thenBy { it.index },
            ).map { it.repo }
    }

    private fun normalizeName(value: String): String = value.lowercase().filter { it.isLetterOrDigit() }

    private fun normalizeText(value: String): String = value.lowercase().replace(Regex("[^\\p{L}\\p{N}]+"), " ").trim()

    private fun labelTokens(label: String): List<String> =
        normalizeText(label)
            .split(' ')
            .filter { it.isNotBlank() }
            .let { parts ->
                val long = parts.filter { it.length >= 3 }
                if (long.isNotEmpty()) long else parts
            }

    private fun appLabelIsUseful(app: DeviceApp): Boolean = app.appName.isNotBlank() && app.appName != app.packageName

    private fun candidatePriority(
        app: DeviceApp,
        fingerprint: String?,
        trustedFingerprints: Set<String>,
    ): Int {
        if (app.isUpdatedSystemApp) return 6
        val installer = app.installerPackageName?.lowercase()
        val origin = app.originatingPackageName?.lowercase()
        if (installer in STORE_INSTALLERS) return 5
        val fp = fingerprint?.trim()?.lowercase()
        if (fp != null && fp in trustedFingerprints) return 0
        if (origin != null && isTrustedOrigin(origin)) return 1
        if (installer != null && isFdroidInstaller(installer)) return 1
        if (origin != null && isBrowserOrigin(origin)) return 2
        if (labelMatchesPackageName(app)) return 3
        if (origin != null && origin !in STORE_INSTALLERS) return 4
        return 3
    }

    private fun isFdroidInstaller(installer: String): Boolean =
        installer.contains("fdroid") || installer.contains("obtainium") || installer.contains("droidify")

    private fun isTrustedOrigin(origin: String): Boolean =
        origin.contains("githubstore") ||
            origin.contains("fdroid") ||
            origin.contains("obtainium") ||
            origin.contains("droidify") ||
            origin.contains("apkupdater") ||
            origin.contains("assistant")

    private fun isBrowserOrigin(origin: String): Boolean = BROWSER_ORIGIN_KEYWORDS.any { origin.contains(it) }

    private fun labelMatchesPackageName(app: DeviceApp): Boolean {
        val label = normalizeName(app.appName)
        if (label.length < 4) return false
        val pkg = app.packageName.lowercase().filter { it.isLetterOrDigit() }
        return pkg.contains(label)
    }

    private fun labelMatchesRepo(
        label: String,
        repo: GithubRepoSummary,
    ): Boolean {
        val labelNorm = normalizeName(label)
        val repoNorm = normalizeName(repo.name)
        if (labelNorm.length < 3 || repoNorm.length < 3) return false
        if (labelNorm == repoNorm) return true
        if (labelNorm.length >= 4 && (labelNorm.startsWith(repoNorm) || repoNorm.startsWith(labelNorm))) return true
        val tokens = labelTokens(label)
        if (tokens.isNotEmpty() && tokens.all { it in repoNorm }) return true
        val description = normalizeText(repo.description.orEmpty())
        val labelText = normalizeText(label)
        return labelText.length >= 5 && description.contains(labelText)
    }

    private suspend fun decisionAllows(
        packageName: String,
        now: Long,
    ): Boolean {
        val row =
            runCatching { externalLinkDao.get(packageName) }
                .getOrNull() ?: return true
        return when (row.state) {
            ExternalLinkState.NEVER_ASK.name -> false
            ExternalLinkState.SKIPPED.name -> row.skipExpiresAt != null && row.skipExpiresAt <= now
            else -> true
        }
    }

    private suspend fun shouldAttempt(
        app: DeviceApp,
        now: Long,
    ): Boolean {
        val stored =
            runCatching { ksafe.safeGet<String?>(attemptKey(app.packageName), null) }
                .getOrNull() ?: return true
        val parts = stored.split(':')
        val storedVersion = parts.getOrNull(0)?.toLongOrNull()
        val attemptedAt = parts.getOrNull(1)?.toLongOrNull()
        if (storedVersion != null && attemptedAt != null && storedVersion == app.versionCode) {
            return now - attemptedAt >= ATTEMPT_RETRY_MS
        }
        return true
    }

    private suspend fun markAttempt(
        app: DeviceApp,
        now: Long,
    ) {
        try {
            ksafe.safePut(attemptKey(app.packageName), "${app.versionCode}:$now")
        } catch (e: CancellationException) {
            throw e
        } catch (_: Throwable) {
            // Recognition retry bookkeeping must never fail the scan.
        }
    }

    private fun attemptKey(packageName: String): String = "installed_recognizer_attempt_v2_$packageName"

    private suspend fun discardPartial(fileName: String) {
        try {
            downloader.discardPartial(fileName)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Throwable) {
        }
    }

    private suspend fun deleteDownloaded(fileName: String) {
        try {
            downloader.deleteDownloadedFile(fileName)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Throwable) {
        }
    }

    private fun nowMillis(): Long = Clock.System.now().toEpochMilliseconds()

    private companion object {
        const val MAX_APPS_PER_RUN = 60
        val STORE_INSTALLERS = setOf("com.android.vending", "com.apkpure.aegon")
        val BROWSER_ORIGIN_KEYWORDS =
            listOf(
                "browser",
                "chrome",
                "chromium",
                "firefox",
                "quetta",
                "brave",
                "opera",
                "ironfox",
                "mull",
                "tor",
                "edge",
            )
        const val MAX_REPOS_FIRST_QUERY = 3
        const val MAX_REPOS_FALLBACK_QUERY = 3
        const val MAX_UNTEXTED_CANDIDATES = 2
        const val SEARCH_PAGE_SIZE = 30
        const val RELEASES_PAGE_SIZE = 5
        const val MAX_RELEASES_PER_REPO = 2
        const val MAX_ASSETS_PER_RELEASE = 2
        const val MAX_ASSET_BYTES = 200L * 1024L * 1024L
        const val DOWNLOAD_TIMEOUT_MS = 60_000L
        const val CORE_QUOTA_RESERVE = 15
        const val ATTEMPT_RETRY_MS = 24L * 60L * 60L * 1000L
        const val ANONYMOUS_SEARCH_SPACING_MS = 6_500L
        const val SIGNED_IN_SEARCH_SPACING_MS = 2_200L
        const val SEARCH_QUOTA_RESERVE = 3
        const val MAX_SEARCH_ATTEMPTS = 2
        const val MAX_SEARCH_WAIT_MS = 90_000L
    }
}
