package com.ipphone.network.filetransfer.engine

import android.content.Context
import android.net.Uri
import android.util.Base64
import com.ipphone.network.connection.ConnectionManager
import com.ipphone.network.protocol.*
import com.ipphone.utils.Constants
import com.ipphone.utils.md5
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import timber.log.Timber
import java.io.File
import java.io.RandomAccessFile
import java.util.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class FileTransferEngine @Inject constructor(
    @ApplicationContext private val context: Context,
    private val connectionManager: ConnectionManager,
    private val preferencesManager: com.ipphone.data.local.datastore.PreferencesManager
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    // --- Sending State ---
    private val activeSendJobs = ConcurrentHashMap<String, Job>()

    // --- Receiving State ---
    // Key = "${transferId}_${fileId}"
    private val randomAccessFiles  = ConcurrentHashMap<String, RandomAccessFile>()
    private val streamInitMutexes  = ConcurrentHashMap<String, Mutex>()
    private val writeMutexes       = ConcurrentHashMap<String, Mutex>()
    private val receivedChunks     = ConcurrentHashMap<String, MutableSet<Int>>()
    private val fileBytesWritten   = ConcurrentHashMap<String, AtomicLong>()
    private val fileTotalChunks    = ConcurrentHashMap<String, AtomicInteger>()
    private val fileNames          = ConcurrentHashMap<String, String>()

    private val _engineEvents = MutableSharedFlow<EngineEvent>(extraBufferCapacity = 128)
    val engineEvents = _engineEvents.asSharedFlow()

    sealed class EngineEvent {
        data class Progress(
            val transferId: String,
            val fileId: String,
            val bytesSent: Long,
            val totalBytes: Long
        ) : EngineEvent()
        data class FileCompleted(
            val transferId: String,
            val fileId: String,
            val path: String
        ) : EngineEvent()
        data class TransferCompleted(val transferId: String) : EngineEvent()
        data class Error(
            val transferId: String,
            val fileId: String?,
            val message: String
        ) : EngineEvent()
    }

    // ─────────────────────────────────────────────────────────
    //  Sending
    // ─────────────────────────────────────────────────────────

    fun sendFile(
        peerId: String,
        transferId: String,
        fileId: String,
        filePath: String,
        fileSize: Long,
        startChunk: Int = 0
    ): Job {
        val jobKey = "${transferId}_$fileId"
        activeSendJobs[jobKey]?.cancel()

        val job = scope.launch {
            try {
                val uri = if (filePath.startsWith("/"))
                    Uri.fromFile(File(filePath))
                else
                    Uri.parse(filePath)

                val inputStream = context.contentResolver.openInputStream(uri)
                    ?: throw Exception("Cannot open file: $filePath")

                val chunkSize   = Constants.MAX_CHUNK_SIZE
                val totalChunks = ((fileSize + chunkSize - 1) / chunkSize).toInt()

                inputStream.use { stream ->
                    var bytesSent = 0L
                    if (startChunk > 0) {
                        val skipAmount = startChunk.toLong() * chunkSize
                        var totalSkipped = 0L
                        while (totalSkipped < skipAmount) {
                            val skipped = stream.skip(skipAmount - totalSkipped)
                            if (skipped == 0L) break
                            totalSkipped += skipped
                        }
                        bytesSent = totalSkipped
                    }

                    val buffer   = ByteArray(chunkSize)
                    var bytesRead: Int
                    var currentChunk = (bytesSent / chunkSize).toInt()

                    while (stream.read(buffer).also { bytesRead = it } != -1) {
                        ensureActive()

                        val chunkData = Base64.encodeToString(buffer, 0, bytesRead, Base64.NO_WRAP)
                        val checksum  = if (bytesRead == chunkSize) buffer.md5() else buffer.copyOf(bytesRead).md5()

                        val chunkMessage = FileChunkMessage(
                            senderId    = preferencesManager.getDeviceUuid(),
                            transferId  = transferId,
                            fileId      = fileId,
                            chunkIndex  = currentChunk,
                            totalChunks = totalChunks,
                            data        = chunkData,
                            checksum    = checksum
                        )

                        var success = false
                        repeat(3) { attempt ->
                            if (connectionManager.sendMessage(peerId, chunkMessage)) {
                                success = true
                                return@repeat
                            }
                            delay(300L * (attempt + 1))
                        }

                        if (!success) throw Exception("Failed to send chunk $currentChunk after retries")

                        bytesSent    += bytesRead
                        currentChunk++

                        _engineEvents.emit(
                            EngineEvent.Progress(transferId, fileId, bytesSent, fileSize)
                        )
                    }
                }
                _engineEvents.emit(EngineEvent.FileCompleted(transferId, fileId, filePath))
            } catch (e: Exception) {
                if (e !is CancellationException) {
                    Timber.e(e, "Error sending file $fileId")
                    _engineEvents.emit(
                        EngineEvent.Error(transferId, fileId, e.message ?: "Unknown error")
                    )
                }
            } finally {
                activeSendJobs.remove(jobKey)
            }
        }
        activeSendJobs[jobKey] = job
        return job
    }

    // ─────────────────────────────────────────────────────────
    //  Receiving
    // ─────────────────────────────────────────────────────────

    suspend fun handleIncomingChunk(
        senderId: String,
        chunk: FileChunkMessage,
        savePath: String
    ) {
        val key = "${chunk.transferId}_${chunk.fileId}"

        // Record totalChunks on first encounter
        fileTotalChunks.getOrPut(key) { AtomicInteger(chunk.totalChunks) }
            .set(chunk.totalChunks)

        // Deduplication
        val seen = receivedChunks.getOrPut(key) {
            Collections.newSetFromMap(ConcurrentHashMap())
        }
        if (!seen.add(chunk.chunkIndex)) {
            sendAck(senderId, chunk, ChunkStatus.OK)
            return
        }

        try {
            val chunkData = Base64.decode(chunk.data, Base64.NO_WRAP)
            if (chunkData.md5() != chunk.checksum) {
                seen.remove(chunk.chunkIndex)
                sendAck(senderId, chunk, ChunkStatus.CHECKSUM_MISMATCH)
                return
            }

            sendAck(senderId, chunk, ChunkStatus.OK)

            // Open/reuse RandomAccessFile for position-based writing
            val initMutex = streamInitMutexes.getOrPut(key) { Mutex() }
            val raf = initMutex.withLock {
                randomAccessFiles.getOrPut(key) {
                    val file = File(savePath)
                    file.parentFile?.mkdirs()
                    RandomAccessFile(file, "rw")
                }
            }

            val writeMutex = writeMutexes.getOrPut(key) { Mutex() }
            writeMutex.withLock {
                val position = chunk.chunkIndex.toLong() * Constants.MAX_CHUNK_SIZE
                raf.seek(position)
                raf.write(chunkData)
            }

            val counter = fileBytesWritten.getOrPut(key) { AtomicLong(0L) }
            val written = counter.addAndGet(chunkData.size.toLong())

            _engineEvents.emit(
                EngineEvent.Progress(chunk.transferId, chunk.fileId, written, -1)
            )

            val totalChunks = fileTotalChunks[key]?.get() ?: chunk.totalChunks
            if (seen.size >= totalChunks) {
                finalizeIncomingFile(chunk.transferId, chunk.fileId, savePath)
            }

        } catch (e: Exception) {
            seen.remove(chunk.chunkIndex)
            Timber.e(e, "Error writing chunk ${chunk.chunkIndex}")
            _engineEvents.emit(
                EngineEvent.Error(chunk.transferId, chunk.fileId, e.message ?: "Write error")
            )
        }
    }

    private suspend fun finalizeIncomingFile(
        transferId: String,
        fileId: String,
        path: String
    ) {
        val key = "${transferId}_${fileId}"

        randomAccessFiles.remove(key)?.let {
            try { it.close() } catch (_: Exception) {}
        }
        streamInitMutexes.remove(key)
        writeMutexes.remove(key)
        receivedChunks.remove(key)
        fileBytesWritten.remove(key)
        fileTotalChunks.remove(key)
        fileNames.remove(key)

        Timber.d("File received completely: $path")
        _engineEvents.emit(EngineEvent.FileCompleted(transferId, fileId, path))
    }

    private suspend fun sendAck(senderId: String, chunk: FileChunkMessage, status: ChunkStatus) {
        connectionManager.sendMessage(
            senderId,
            ChunkAckMessage(
                senderId   = preferencesManager.getDeviceUuid(),
                transferId = chunk.transferId,
                fileId     = chunk.fileId,
                chunkIndex = chunk.chunkIndex,
                status     = status
            )
        )
    }

    fun cancelTransfer(transferId: String) {
        activeSendJobs.keys
            .filter { it.startsWith(transferId) }
            .forEach { key ->
                activeSendJobs.remove(key)?.cancel()
            }
        
        // Cleanup receiving resources
        randomAccessFiles.keys
            .filter { it.startsWith(transferId) }
            .forEach { key ->
                randomAccessFiles.remove(key)?.let {
                    try { it.close() } catch (_: Exception) {}
                }
                streamInitMutexes.remove(key)
                writeMutexes.remove(key)
                receivedChunks.remove(key)
                fileBytesWritten.remove(key)
                fileTotalChunks.remove(key)
                fileNames.remove(key)
            }
    }

    fun pauseTransfer(transferId: String) {
        activeSendJobs.keys
            .filter { it.startsWith(transferId) }
            .forEach { key ->
                activeSendJobs.remove(key)?.cancel()
            }
    }
}

