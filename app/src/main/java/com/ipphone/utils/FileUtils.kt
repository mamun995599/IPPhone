package com.ipphone.utils

import android.content.Context
import android.net.Uri
import android.provider.MediaStore
import android.provider.OpenableColumns
import android.webkit.MimeTypeMap
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.security.MessageDigest

object FileUtils {

    fun getFileName(context: Context, uri: Uri): String? {
        var name: String? = null

        when (uri.scheme) {
            "content" -> {
                context.contentResolver.query(uri, null, null, null, null)?.use { cursor ->
                    if (cursor.moveToFirst()) {
                        val nameIndex = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                        if (nameIndex != -1) {
                            name = cursor.getString(nameIndex)
                        }
                    }
                }
            }
            "file" -> {
                name = uri.lastPathSegment
            }
        }

        return name
    }

    fun getFileSize(context: Context, uri: Uri): Long {
        var size = 0L

        when (uri.scheme) {
            "content" -> {
                context.contentResolver.query(uri, null, null, null, null)?.use { cursor ->
                    if (cursor.moveToFirst()) {
                        val sizeIndex = cursor.getColumnIndex(OpenableColumns.SIZE)
                        if (sizeIndex != -1) {
                            size = cursor.getLong(sizeIndex)
                        }
                    }
                }
            }
            "file" -> {
                uri.path?.let { path ->
                    size = File(path).length()
                }
            }
        }

        return size
    }

    fun getMimeType(context: Context, uri: Uri): String? {
        return when (uri.scheme) {
            "content" -> context.contentResolver.getType(uri)
            "file" -> {
                val extension = MimeTypeMap.getFileExtensionFromUrl(uri.toString())
                MimeTypeMap.getSingleton().getMimeTypeFromExtension(extension)
            }
            else -> null
        }
    }

    fun calculateMD5(file: File): String {
        val md = MessageDigest.getInstance("MD5")
        FileInputStream(file).use { fis ->
            val buffer = ByteArray(8192)
            var bytesRead: Int
            while (fis.read(buffer).also { bytesRead = it } != -1) {
                md.update(buffer, 0, bytesRead)
            }
        }
        return md.digest().toHexString()
    }

    fun calculateMD5(data: ByteArray): String {
        val md = MessageDigest.getInstance("MD5")
        return md.digest(data).toHexString()
    }

    /**
     * Creates a unique filename to avoid overwriting existing files.
     * Handles large files correctly by preserving the original extension.
     */
    fun createUniqueFile(directory: File, fileName: String): File {
        var file = File(directory, fileName)
        if (!file.exists()) return file

        val nameWithoutExtension = fileName.substringBeforeLast('.', "")
        val extension = fileName.substringAfterLast('.', "")

        var counter = 1
        while (file.exists()) {
            val newName = if (extension.isNotEmpty()) {
                "${nameWithoutExtension}_$counter.$extension"
            } else {
                "${nameWithoutExtension}_$counter"
            }
            file = File(directory, newName)
            counter++
        }

        return file
    }

    fun getDownloadsDirectory(context: Context): File {
        val dir = File(context.getExternalFilesDir(null), "IPPhone")
        if (!dir.exists()) {
            dir.mkdirs()
        }
        return dir
    }

    fun getInternalSentDirectory(context: Context): File {
        val dir = File(context.filesDir, "sent_media")
        if (!dir.exists()) dir.mkdirs()
        return dir
    }

    fun getInternalReceivedDirectory(context: Context): File {
        val dir = File(context.filesDir, "received_media")
        if (!dir.exists()) dir.mkdirs()
        return dir
    }

    fun copyUriToInternal(context: Context, uri: Uri, targetFile: File): Boolean {
        return try {
            context.contentResolver.openInputStream(uri)?.use { input ->
                FileOutputStream(targetFile).use { output ->
                    input.copyTo(output)
                }
            }
            true
        } catch (e: Exception) {
            false
        }
    }

    fun deleteRecursively(file: File): Boolean {
        if (file.isDirectory) {
            file.listFiles()?.forEach { child ->
                deleteRecursively(child)
            }
        }
        return file.delete()
    }

    fun copyFile(source: File, destination: File) {
        FileInputStream(source).use { input ->
            FileOutputStream(destination).use { output ->
                input.copyTo(output)
            }
        }
    }

    fun getAllFilesInDirectory(directory: File): List<File> {
        val files = mutableListOf<File>()

        directory.listFiles()?.forEach { file ->
            if (file.isDirectory) {
                files.addAll(getAllFilesInDirectory(file))
            } else {
                files.add(file)
            }
        }

        return files
    }
}

