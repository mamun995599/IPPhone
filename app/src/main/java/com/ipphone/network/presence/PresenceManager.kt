package com.ipphone.network.presence

import android.content.Context
import android.net.wifi.WifiManager
import com.ipphone.data.local.database.dao.UserDao
import com.ipphone.data.local.database.entity.UserEntity
import com.ipphone.data.local.datastore.PreferencesManager
import com.ipphone.network.connection.ConnectionManager
import com.ipphone.network.protocol.HeartbeatMessage
import com.ipphone.utils.Constants
import com.ipphone.utils.getBestLocalIpAddress
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import timber.log.Timber
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.util.Collections
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class PresenceManager @Inject constructor(
    private val context: Context,
    private val preferencesManager: PreferencesManager,
    private val userDao: UserDao,
    private val connectionManager: ConnectionManager
) {
    private val scope              = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val listenerDispatcher = Dispatchers.IO.limitedParallelism(1)

    private val _onlineDevices = MutableStateFlow<Set<String>>(emptySet())
    val onlineDevices: StateFlow<Set<String>> = _onlineDevices.asStateFlow()

    private var listenerSocket: DatagramSocket? = null
    private var senderSocket: DatagramSocket?   = null

    private var heartbeatJob: Job? = null
    private var listenerJob: Job?  = null
    private var cleanupJob: Job?   = null

    @Volatile private var tcpPort: Int = Constants.TCP_PORT

    private val lastSeenTimestamps = mutableMapOf<String, Long>()
    private val lastKnownIp        = mutableMapOf<String, String>()

    // =========================================================================
    //  Lifecycle
    // =========================================================================

    fun start(tcpPort: Int) {
        stop()
        this.tcpPort = tcpPort
        try {
            listenerSocket = DatagramSocket(null).apply {
                reuseAddress     = true
                soTimeout        = 10_000
                receiveBufferSize = 64 * 1024
                bind(InetSocketAddress(Constants.UDP_PORT))
            }
            senderSocket = DatagramSocket()

            startHeartbeatBroadcaster()
            startHeartbeatListener()
            startCleanupJob()

            val localIp   = getLocalIpAddress()
            val isHotspot = isHotspotHost()
            Timber.d("PresenceManager started | UDP=${Constants.UDP_PORT} TCP=$tcpPort localIP=$localIp hotspot=$isHotspot")
        } catch (e: Exception) {
            Timber.e(e, "PresenceManager start failed")
        }
    }

    fun stop() {
        heartbeatJob?.cancel(); listenerJob?.cancel(); cleanupJob?.cancel()
        heartbeatJob = null; listenerJob = null; cleanupJob = null
        try { listenerSocket?.close() } catch (_: Exception) {}
        try { senderSocket?.close()   } catch (_: Exception) {}
        listenerSocket = null; senderSocket = null
        _onlineDevices.value = emptySet()
        lastSeenTimestamps.clear(); lastKnownIp.clear()
        Timber.d("PresenceManager stopped")
    }

    fun isDeviceOnline(deviceId: String): Boolean = _onlineDevices.value.contains(deviceId)

    // =========================================================================
    //  Network topology helpers
    // =========================================================================

    /**
     * Hotspot AP mode detect করে।
     * WifiManager IP = 0 কিন্তু wlan/ap interface এ IP আছে = hotspot host।
     */
    private fun isHotspotHost(): Boolean {
        try {
            @Suppress("DEPRECATION")
            val wm = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
            if ((wm.connectionInfo?.ipAddress ?: 0) != 0) return false  // WiFi client

            val prefixes = listOf("wlan", "ap", "swlan", "softap")
            val ifaces   = Collections.list(NetworkInterface.getNetworkInterfaces()) ?: return false
            for (iface in ifaces) {
                if (!iface.isUp || iface.isLoopback) continue
                val name = iface.name.lowercase()
                if (!prefixes.any { name.startsWith(it) }) continue
                for (addr in Collections.list(iface.inetAddresses)) {
                    if (addr !is Inet4Address || addr.isLoopbackAddress || addr.isLinkLocalAddress) continue
                    val ip = addr.hostAddress ?: continue
                    if (ip.isNotEmpty()) return true
                }
            }
        } catch (_: Exception) {}
        return false
    }

    /**
     * সব active IPv4 broadcast address বের করে।
     *
     * কেন সব interface এর broadcast দরকার:
     *   - Hotspot host: wlan0/ap0 এ 10.51.10.x subnet → broadcast 10.51.10.255
     *   - WiFi client: wlan0 এ 192.168.x.x → broadcast 192.168.x.255
     *   - উভয় ক্ষেত্রে সব interface এ broadcast করলে সব peer পাবে
     *
     * Fallback: 255.255.255.255 (limited broadcast, সবসময় কাজ করে)
     */
    private fun getAllBroadcastAddresses(): List<String> {
        val results = mutableListOf<String>()
        try {
            val ifaces = Collections.list(NetworkInterface.getNetworkInterfaces()) ?: emptyList()
            for (iface in ifaces) {
                if (!iface.isUp || iface.isLoopback) continue
                for (ia in iface.interfaceAddresses) {
                    val addr = ia.address
                    if (addr !is Inet4Address) continue
                    if (addr.isLoopbackAddress || addr.isLinkLocalAddress) continue
                    val broadcast = ia.broadcast ?: continue
                    val bs = broadcast.hostAddress ?: continue
                    if (bs !in results) {
                        results.add(bs)
                        Timber.v("Broadcast addr: $bs (iface=${iface.name})")
                    }
                }
            }
        } catch (e: Exception) {
            Timber.e(e, "getAllBroadcastAddresses failed")
        }
        if (results.isEmpty()) results.add("255.255.255.255")
        return results
    }

    fun getLocalIpAddress(): String? = getBestLocalIpAddress()

    // =========================================================================
    //  Heartbeat broadcaster
    // =========================================================================

    private fun startHeartbeatBroadcaster() {
        heartbeatJob = scope.launch {
            while (isActive) {
                try { broadcastHeartbeat() }
                catch (e: Exception) { Timber.e(e, "Heartbeat error") }
                delay(Constants.HEARTBEAT_INTERVAL_MS)
            }
        }
    }

    private suspend fun broadcastHeartbeat() {
        val socket = senderSocket ?: return
        val myId   = preferencesManager.getDeviceUuid()
        val myName = preferencesManager.getDeviceName()

        val heartbeat = HeartbeatMessage(
            senderId   = myId,
            deviceName = myName,
            tcpPort    = tcpPort
        )
        val json  = com.ipphone.network.protocol.protocolJson
            .encodeToString(HeartbeatMessage.serializer(), heartbeat)
        val bytes = json.toByteArray(Charsets.UTF_8)

        // সব broadcast address এ পাঠাই — hotspot + regular WiFi উভয়ই cover করে
        val targets = getAllBroadcastAddresses()
        for (addr in targets) {
            try {
                socket.send(
                    DatagramPacket(bytes, bytes.size, InetAddress.getByName(addr), Constants.UDP_PORT)
                )
                Timber.v("Heartbeat → $addr")
            } catch (e: Exception) {
                Timber.w("Heartbeat failed on $addr: ${e.message}")
            }
        }
    }

    // =========================================================================
    //  Heartbeat listener
    // =========================================================================

    private fun startHeartbeatListener() {
        listenerJob = scope.launch(listenerDispatcher) {
            val buf = ByteArray(4096)
            while (isActive) {
                try {
                    val socket = listenerSocket ?: break
                    val packet = DatagramPacket(buf, buf.size)
                    socket.receive(packet)

                    val json = String(packet.data, 0, packet.length, Charsets.UTF_8)
                    val heartbeat = try {
                        com.ipphone.network.protocol.protocolJson
                            .decodeFromString<HeartbeatMessage>(json)
                    } catch (_: Exception) { continue }

                    val senderIp = packet.address.hostAddress ?: continue
                    handleHeartbeat(heartbeat, senderIp)

                } catch (_: java.net.SocketTimeoutException) {
                    continue
                } catch (e: Exception) {
                    if (isActive) Timber.e(e, "UDP receive error")
                }
            }
        }
    }

    private suspend fun handleHeartbeat(heartbeat: HeartbeatMessage, senderIp: String) {
        val deviceId = heartbeat.senderId
        val myId     = preferencesManager.getDeviceUuid()
        if (deviceId == myId) return

        lastSeenTimestamps[deviceId] = System.currentTimeMillis()

        val dbUser     = userDao.getUserById(deviceId)
        val storedIp   = dbUser?.ipAddress
        val storedPort = dbUser?.tcpPort ?: 0

        val ipChanged   = storedIp != null && storedIp != senderIp
        val portChanged = storedPort > 0   && storedPort != heartbeat.tcpPort

        if (ipChanged || portChanged) {
            Timber.d("IP/port changed for $deviceId: old=$storedIp:$storedPort new=$senderIp:${heartbeat.tcpPort} — closing stale connection")
            connectionManager.closeConnection(deviceId)
        }

        if (dbUser != null) {
            userDao.updatePresence(deviceId, senderIp, heartbeat.tcpPort)
        } else {
            userDao.insert(
                UserEntity(
                    uuid         = deviceId,
                    deviceName   = heartbeat.deviceName,
                    profileImage = null,
                    ipAddress    = senderIp,
                    tcpPort      = heartbeat.tcpPort,
                    pairingState = "NONE",
                    isBlocked    = false,
                    blockedAt    = null,
                    pairedAt     = null,
                    lastSeen     = System.currentTimeMillis(),
                    createdAt    = System.currentTimeMillis(),
                    updatedAt    = System.currentTimeMillis()
                )
            )
            Timber.d("New user from heartbeat: $deviceId @ $senderIp:${heartbeat.tcpPort}")
        }

        lastKnownIp[deviceId] = senderIp
        _onlineDevices.update { it + deviceId }
        Timber.v("Heartbeat from $deviceId @ $senderIp:${heartbeat.tcpPort}")
    }

    // =========================================================================
    //  Cleanup job
    // =========================================================================

    private fun startCleanupJob() {
        cleanupJob = scope.launch {
            while (isActive) {
                delay(Constants.HEARTBEAT_INTERVAL_MS)
                val now     = System.currentTimeMillis()
                val timeout = Constants.PRESENCE_TIMEOUT_MS + Constants.PRESENCE_GRACE_PERIOD_MS

                val timedOut = lastSeenTimestamps.entries
                    .filter { now - it.value > timeout }
                    .map { it.key }

                if (timedOut.isNotEmpty()) {
                    timedOut.forEach {
                        lastSeenTimestamps.remove(it)
                        lastKnownIp.remove(it)
                        Timber.d("Device timed out: $it")
                    }
                    _onlineDevices.update { it - timedOut.toSet() }
                }
            }
        }
    }
}