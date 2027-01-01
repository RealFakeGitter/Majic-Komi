package zed.rainxch.core.data.services

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import okhttp3.OkHttpClient
import zed.rainxch.core.data.data_source.TokenStore
import zed.rainxch.core.data.download.AtomicFileFinalizer
import zed.rainxch.core.data.download.DefaultDownloadTargetResolver
import zed.rainxch.core.data.download.DownloadFailureException
import zed.rainxch.core.data.download.DownloadFileKeyLock
import zed.rainxch.core.data.download.DownloadStoragePreflight
import zed.rainxch.core.data.download.NoOpActiveTransferTracker
import zed.rainxch.core.data.download.NoOpDownloadStoragePreflight
import zed.rainxch.core.data.network.ProxyManager
import zed.rainxch.core.data.scheduling.MonotonicClock
import zed.rainxch.core.data.scheduling.NetworkGateway
import zed.rainxch.core.domain.diagnostics.DiagnosticReporter
import zed.rainxch.core.domain.diagnostics.NoOpDiagnosticReporter
import zed.rainxch.core.domain.model.settings.ProxyConfig
import zed.rainxch.core.domain.model.settings.ProxyScope
import zed.rainxch.core.domain.network.DigestVerifier
import zed.rainxch.core.domain.network.DownloadTargetResolver
import zed.rainxch.core.domain.network.DownloadTargetSnapshot
import zed.rainxch.core.domain.network.TargetDirectoryStatus
import zed.rainxch.core.domain.scheduling.FailureCode
import zed.rainxch.core.domain.system.FileLocationsProvider
import zed.rainxch.core.domain.utils.AssetFileName
import java.io.File
import java.nio.file.Files
import co.touchlab.kermit.Logger
import zed.rainxch.core.data.download.PartialNaming
import java.util.UUID

@Suppress("LongParameterList")
class DesktopDownloader(
    private val files: FileLocationsProvider,
    tokenStore: TokenStore,
    digestVerifier: DigestVerifier,
    gateway: NetworkGateway? = null,
    monotonicClock: MonotonicClock? = null,
    diagnosticReporter: DiagnosticReporter = NoOpDiagnosticReporter,
    fileKeyLock: DownloadFileKeyLock = DownloadFileKeyLock(diagnosticReporter),
    shutdownFlushRegistry: DesktopShutdownFlushRegistry? = null,
    private val targetResolver: DownloadTargetResolver? = null,
    storagePreflight: DownloadStoragePreflight = NoOpDownloadStoragePreflight,
    atomicFileFinalizer: AtomicFileFinalizer = AtomicFileFinalizer(diagnosticReporter),
    proxyConfigFlow: StateFlow<ProxyConfig?>? = null,
    proxyConfigProvider: () -> ProxyConfig = {
        ProxyManager.currentConfig(ProxyScope.DOWNLOAD)
                                },
    downloadClientFactory: ((ProxyConfig) -> OkHttpClient)? = null,
    private val pickedArchivesDir: suspend () -> String? = { null },
) : BaseOkHttpDownloader(
        tokenStore = tokenStore,
        digestVerifier = digestVerifier,
        gateway = gateway,
        monotonicClock = monotonicClock,
        diagnosticReporter = diagnosticReporter,
        fileKeyLock = fileKeyLock,
        activeTransferTracker = shutdownFlushRegistry ?: NoOpActiveTransferTracker,
        storagePreflight = storagePreflight,
        atomicFileFinalizer = atomicFileFinalizer,
        proxyConfigFlow = proxyConfigFlow,
        proxyConfigProvider = proxyConfigProvider,
        downloadClientFactory = downloadClientFactory,
                ) {
    private val archiveMoveLock = Mutex()

    override suspend fun resolveAttemptTargetDir(
        targetDirSnapshot: String?,
        downloadId: String,
    ): ResolvedDownloadTarget {
        val snapshot =
            when {
                targetDirSnapshot != null -> {
                    DownloadTargetSnapshot(
                        directoryPath = targetDirSnapshot,
                        isCustomDirectory = targetDirSnapshot != files.userDownloadsDir(),
                    )
                }

                targetResolver != null -> {
                    targetResolver.resolveForNewDownload()
    }

                else -> {
                    val dir = File(files.userDownloadsDir())
                    if (!dir.exists()) dir.mkdirs()
                    return ResolvedDownloadTarget(dir = dir)
    }
        }
        val status =
            targetResolver?.verifyWritable(snapshot)
                ?: DefaultDownloadTargetResolver.defaultDirectoryProbe(File(snapshot.directoryPath))
        if (status is TargetDirectoryStatus.Unavailable) {
            reportTargetUnavailable(downloadId, snapshot, status.reason)
            throw DownloadFailureException(
                failureCode = FailureCode.InsufficientStorage,
                targetDirectoryUnavailable = true,
                message = "Download target directory unavailable (${snapshot.directoryPath}): ${status.reason}",
            )
        }
        return ResolvedDownloadTarget(dir = File(snapshot.directoryPath))
    }

    override fun defaultDownloadDirectories(): List<File> =
        listOf(
            File(files.userDownloadsDir()),
            File(files.internalDownloadsDir()),
        ).distinctBy { it.absolutePath }

    override fun candidateDownloadDirectories(targetDirSnapshot: String?): List<File> =
        listOf(File(targetDirSnapshot ?: files.userDownloadsDir()))

    override fun defaultSaveDirectory(): File = File(files.userDownloadsDir())

    override suspend fun moveToArchivesDir(
        filePath: String,
        originalName: String,
    ): String =
        withContext(Dispatchers.IO) {
            val rawName =
                suggestedFileName?.takeIf { it.isNotBlank() }
                    ?: url
                        .substringAfterLast('/')
                        .substringBefore('?')
                        .substringBefore('#')
                        .ifBlank { "asset-${UUID.randomUUID()}" }
            val safeName = rawName.substringAfterLast('/').substringAfterLast('\\')
            require(safeName.isNotBlank() && safeName != "." && safeName != "..") {
                "Invalid file name: $rawName"
            }

            val file = File(files.userDownloadsDir(), safeName)
            Logger.d { "saveToFile downloading file..." }
            download(url, suggestedFileName).collect { }

            file.absolutePath
        }

    override suspend fun getDownloadedFilePath(fileName: String): String? =
        withContext(Dispatchers.IO) {
            val file = File(files.userDownloadsDir(), fileName)
            if (file.exists() && file.length() > 0) file.absolutePath else null
        }

    override suspend fun deleteDownloadedFile(fileName: String): Boolean =
        withContext(Dispatchers.IO) {
            val dir = File(files.userDownloadsDir())
            val safeName = fileName.substringAfterLast('/').substringAfterLast('\\')
            if (safeName.isBlank() || safeName == "." || safeName == "..") return@withContext false
            File(dir, safeName).delete()
        }

    override suspend fun cancelDownload(fileName: String): Boolean =
        withContext(Dispatchers.IO) {
            val ids = idsByName.remove(fileName)?.toList().orEmpty()
            if (ids.isEmpty()) return@withContext false

            for (id in ids) {
                cancelRequested.add(id)
                activeDownloads.remove(id)?.takeIf { !it.isCanceled() }?.cancel()
            }
            true
        }

    override suspend fun discardPartial(fileName: String): Boolean =
        withContext(Dispatchers.IO) {
            cancelDownload(fileName)

            val dir = File(files.userDownloadsDir())
            val lock = nameLocks[fileName]
            if (lock == null) {
                deletePartialPair(dir, fileName)
            } else {
                lock.withLock { deletePartialPair(dir, fileName) }
            }
        }

    private fun deletePartialPair(
        dir: File,
        safeName: String,
    ): Boolean {
        val partRemoved = File(dir, PartialNaming.part(safeName)).delete()
        val metaRemoved = File(dir, PartialNaming.meta(safeName)).delete()
        return partRemoved || metaRemoved
    }
    }
}
