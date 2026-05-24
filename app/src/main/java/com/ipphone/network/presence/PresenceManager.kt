package com.ipphone.network.presence

import android.content.Context
import android.net.wifi.WifiManager
import com.ipphone.data.local.database.dao.UserDao
import com.ipphone.data.local.database.entity.UserEntity
import com.ipphone.data.local.datastore.PreferencesManager
import com.ipphone.network.connection.ConnectionManager
import com.ipphone.network.protocol.HeartbeatMessage
import com.ipphone.utils.Constants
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
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val listenerDispatcher = Dispatchers.IO.limitedParallelism(1)

    private val _onlineDevices = MutableStateFlow<Set<String>>(emptySet())
    val onlineDevices: StateFlow<Set<String>> = _onlineDevices.asStateFlow()

    private var listenerSocket: DatagramSocket? = null
    private var senderSocket: DatagramSocket? = null

    private var heartbeatJob: Job? = null
    private var listenerJob: Job? = null
    private var cleanupJob: Job? = null

    @Volatile private var tcpPort: Int = Constants.TCP_PORT

    private val lastSeenTimestamps = mutableMapOf<String, Long>()
    private val lastKnownIp = mutableMapOf<String, String>()

    // ─────────────────────────────────────────────────────────
    //  Lifecycle
    // ─────────────────────────────────────────────────────────

    fun start(tcpPort: Int) {
        stop()
        this.tcpPort = tcpPort
        try {
            listenerSocket = DatagramSocket(null).apply {
                reuseAddress = true
                soTimeout = 10000
                bind(InetSocketAddress(Constants.UDP_PORT))
                receiveBufferSize = 64 * 1024
            }

            senderSocket = DatagramSocket()

            startHeartbeatBroadcaster()
            startHeartbeatListener()
            startCleanupJob()

            Timber.d("PresenceManager started (UDP listen=${Constants.UDP_PORT}, TCP=$tcpPort)")
        } catch (e: Exception) {
            Timber.e(e, "Failed to start PresenceManager")
        }
    }

    fun stop() {
        heartbeatJob?.cancel()
        listenerJob?.cancel()
        cleanupJob?.cancel()
        heartbeatJob = null
        listenerJob = null
        cleanupJob = null

        try { listenerSocket?.close() } catch (_: Exception) {}
        try { senderSocket?.close() } catch (_: Exception) {}
        listenerSocket = null
        senderSocket = null

        _onlineDevices.value = emptySet()
        lastSeenTimestamps.clear()
        lastKnownIp.clear()
        Timber.d("PresenceManager stopped")
    }

    fun isDeviceOnline(deviceId: String): Boolean =
        _onlineDevices.value.contains(deviceId)

    // ─────────────────────────────────────────────────────────
    //  Heartbeat broadcaster
    // ─────────────────────────────────────────────────────────

    private fun startHeartbeatBroadcaster() {
        heartbeatJob = scope.launch {
            while (isActive) {
                try {
                    broadcastHeartbeat()
                } catch (e: Exception) {
                    Timber.e(e, "Heartbeat broadcast error")
                }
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

        val broadcastAddress = getBroadcastAddress() ?: return
        val packet = DatagramPacket(
            bytes, bytes.size,
            InetAddress.getByName(broadcastAddress),
            Constants.UDP_PORT
        )

        socket.send(packet)
    }

    // ─────────────────────────────────────────────────────────
    //  Heartbeat listener
    // ─────────────────────────────────────────────────────────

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

                } catch (e: java.net.SocketTimeoutException) {
                    continue
                } catch (e: Exception) {
                    if (isActive) Timber.e(e, "Error receiving UDP heartbeat")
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
            Timber.d(
                "IP/port change detected for $deviceId " +
                        "(old=$storedIp:$storedPort new=$senderIp:${heartbeat.tcpPort}) — " +
                        "closing stale connection"
            )
            connectionManager.closeConnection(deviceId)
        }

        if (dbUser != null) {
            // Update existing row with latest IP + port
            userDao.updatePresence(deviceId, senderIp, heartbeat.tcpPort)
        } else {
            // FIX: Device not yet in DB — insert a minimal placeholder so
            // ConnectionManager can look up IP+port for outbound connections.
            // Without this, getUserById() returns null → createConnection()
            // returns null → every send attempt fails with a silent null return
            // even though the device is reachable.
            val newUser = UserEntity(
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
            userDao.insert(newUser)
            Timber.d("Inserted placeholder user from heartbeat: $deviceId @ $senderIp:${heartbeat.tcpPort}")
        }

        lastKnownIp[deviceId] = senderIp
        _onlineDevices.update { it + deviceId }

        Timber.v("Heartbeat from $deviceId @ $senderIp:${heartbeat.tcpPort}")
    }

    // ─────────────────────────────────────────────────────────
    //  Cleanup job
    // ─────────────────────────────────────────────────────────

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
                    timedOut.forEach { deviceId ->
                        lastSeenTimestamps.remove(deviceId)
                        lastKnownIp.remove(deviceId)
                        Timber.d("Device timed out (offline): $deviceId")
                    }
                    _onlineDevices.update { it - timedOut.toSet() }
                }
            }
        }
    }

    // ─────────────────────────────────────────────────────────
    //  Utility
    // ─────────────────────────────────────────────────────────

    private fun getBroadcastAddress(): String? {
        return try {
            val wifiManager = context.applicationContext
                .getSystemService(Context.WIFI_SERVICE) as WifiManager
            @Suppress("DEPRECATION")
            val dhcpInfo = wifiManager.dhcpInfo
            val host = dhcpInfo.ipAddress or dhcpInfo.netmask.inv()
            String.format(
                "%d.%d.%d.%d",
                host and 0xFF,
                (host shr 8) and 0xFF,
                (host shr 16) and 0xFF,
                (host shr 24) and 0xFF
            )
        } catch (e: Exception) {
            Timber.e(e, "Could not determine broadcast address")
            "255.255.255.255"
        }
    }

    fun getLocalIpAddress(): String? {
        return try {
            val interfaces = Collections.list(NetworkInterface.getNetworkInterfaces())
            for (iface in interfaces) {
                val addresses = Collections.list(iface.inetAddresses)
                for (addr in addresses) {
                    if (!addr.isLoopbackAddress && addr is java.net.Inet4Address) {
                        return addr.hostAddress
                    }
                }
            }
            null
        } catch (e: Exception) {
            Timber.e(e, "Could not determine local IP address")
            null
        }
    }
}