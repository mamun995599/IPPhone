package com.ipphone.utils

import android.content.Context
import android.net.wifi.WifiManager
import android.text.format.Formatter
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.catch
import timber.log.Timber
import java.net.InetAddress
import java.security.MessageDigest
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import java.util.UUID

// Flow Extensions
fun <T> Flow<T>.catchAndLog(): Flow<T> = catch { e ->
    Timber.e(e, "Flow error")
}

// Context Extensions
fun Context.getDeviceIpAddress(): String? {
    val wifiManager = applicationContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
    val ipInt = wifiManager.connectionInfo.ipAddress
    return if (ipInt != 0) {
        Formatter.formatIpAddress(ipInt)
    } else null
}

fun Context.isWifiConnected(): Boolean {
    val wifiManager = applicationContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
    return wifiManager.isWifiEnabled && wifiManager.connectionInfo.networkId != -1
}

// String Extensions
fun String.toUUID(): UUID = UUID.fromString(this)

fun String.md5(): String {
    val md = MessageDigest.getInstance("MD5")
    val digest = md.digest(toByteArray())
    return digest.joinToString("") { "%02x".format(it) }
}

// ByteArray Extensions
fun ByteArray.toHexString(): String = joinToString("") { "%02x".format(it) }

fun ByteArray.md5(): String {
    val md = MessageDigest.getInstance("MD5")
    val digest = md.digest(this)
    return digest.toHexString()
}

// Long Extensions
fun Long.toFormattedTime(): String {
    val sdf = SimpleDateFormat("HH:mm", Locale.getDefault())
    return sdf.format(Date(this))
}

fun Long.toFormattedDate(): String {
    val sdf = SimpleDateFormat("MMM dd, yyyy", Locale.getDefault())
    return sdf.format(Date(this))
}

fun Long.toFormattedDateTime(): String {
    val sdf = SimpleDateFormat("MMM dd, yyyy HH:mm", Locale.getDefault())
    return sdf.format(Date(this))
}

fun Long.toRelativeTime(): String {
    val now = System.currentTimeMillis()
    val diff = now - this
    
    return when {
        diff < 60_000 -> "Just now"
        diff < 3600_000 -> "${diff / 60_000} min ago"
        diff < 86400_000 -> "${diff / 3600_000} hours ago"
        diff < 604800_000 -> "${diff / 86400_000} days ago"
        else -> toFormattedDate()
    }
}

// Size formatting
fun Long.toFormattedSize(): String {
    val kb = 1024.0
    val mb = kb * 1024
    val gb = mb * 1024
    
    return when {
        this < kb -> "$this B"
        this < mb -> "%.1f KB".format(this / kb)
        this < gb -> "%.1f MB".format(this / mb)
        else -> "%.2f GB".format(this / gb)
    }
}

// Duration formatting
fun Long.toFormattedDuration(): String {
    val seconds = this / 1000
    val minutes = seconds / 60
    val hours = minutes / 60
    
    return when {
        hours > 0 -> "%d:%02d:%02d".format(hours, minutes % 60, seconds % 60)
        else -> "%d:%02d".format(minutes, seconds % 60)
    }
}

// Transfer speed formatting
fun Long.toTransferSpeed(): String {
    val kb = 1024.0
    val mb = kb * 1024
    
    return when {
        this < kb -> "$this B/s"
        this < mb -> "%.1f KB/s".format(this / kb)
        else -> "%.1f MB/s".format(this / mb)
    }
}

// InetAddress Extensions
fun InetAddress.isLocalNetwork(): Boolean {
    val address = hostAddress ?: return false
    return address.startsWith("192.168.") ||
            address.startsWith("10.") ||
            address.startsWith("172.16.") ||
            address.startsWith("172.17.") ||
            address.startsWith("172.18.") ||
            address.startsWith("172.19.") ||
            address.startsWith("172.20.") ||
            address.startsWith("172.21.") ||
            address.startsWith("172.22.") ||
            address.startsWith("172.23.") ||
            address.startsWith("172.24.") ||
            address.startsWith("172.25.") ||
            address.startsWith("172.26.") ||
            address.startsWith("172.27.") ||
            address.startsWith("172.28.") ||
            address.startsWith("172.29.") ||
            address.startsWith("172.30.") ||
            address.startsWith("172.31.")
}
