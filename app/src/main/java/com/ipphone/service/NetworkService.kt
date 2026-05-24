package com.ipphone.service

import android.app.Notification
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.net.Uri
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import android.provider.Settings
import androidx.core.app.NotificationCompat
import com.ipphone.MainActivity
import com.ipphone.R
import com.ipphone.IPPhoneApp
import com.ipphone.data.local.datastore.PreferencesManager
import com.ipphone.network.calling.CallManager
import com.ipphone.network.connection.ConnectionManager
import com.ipphone.network.discovery.DiscoveryManager
import com.ipphone.network.messaging.MessagingEngine
import com.ipphone.network.presence.PresenceManager
import com.ipphone.utils.Constants
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import timber.log.Timber
import javax.inject.Inject

/**
 * BUG FIX — Network Bug #1: After WiFi disconnect/reconnect the app stops
 * working entirely (chat, calls, pairing) and only online/offline status
 * continues to function.
 *
 * Root cause: When a device reconnects to WiFi it receives a new IP address.
 * The peer still has the old IP address cached in its UserDao row.  All TCP
 * connection attempts therefore fail because:
 *   a) The outgoing socket tries to connect to the old (now unreachable) IP.
 *   b) The inbound TCP server is bound to the OLD interface and does not
 *      rebind after the network change.
 *   c) NSD (mDNS) still advertises the old port/address until re-registered.
 *
 * Fix implemented here:
 *   1. Register a ConnectivityManager.NetworkCallback that fires on BOTH
 *      onAvailable() AND onLinkPropertiesChanged() (covers DHCP renewals
 *      that change the IP without a full disconnect event).
 *   2. scheduleRestart() tears down the entire stack (presence UDP sockets,
 *      TCP server, NSD registration) and waits 800 ms for the OS to finish
 *      bringing the new interface up, then re-initialises everything.
 *   3. A debounce flag (isRestarting) prevents overlapping restarts when
 *      WiFi hand-off fires several callbacks in quick succession.
 *   4. After re-init, PresenceManager immediately broadcasts a heartbeat
 *      with the new IP/port so paired peers update their UserDao rows and
 *      close any stale cached sockets (see PresenceManager.kt).
 */
@AndroidEntryPoint
class NetworkService : Service() {

    @Inject lateinit var discoveryManager: DiscoveryManager
    @Inject lateinit var presenceManager: PresenceManager
    @Inject lateinit var connectionManager: ConnectionManager
    @Inject lateinit var preferencesManager: PreferencesManager
    @Inject lateinit var callManager: CallManager
    @Inject lateinit var messagingEngine: MessagingEngine

    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var networkCallback: ConnectivityManager.NetworkCallback? = null

    /** Debounce: prevent overlapping restart attempts. */
    @Volatile private var isRestarting = false

    // ─────────────────────────────────────────────────────────
    //  Lifecycle
    // ─────────────────────────────────────────────────────────

    override fun onCreate() {
        super.onCreate()
        Timber.d("NetworkService created")

        // Start foreground FIRST — 5 s window after startForegroundService()
        startForeground(Constants.NOTIFICATION_ID_NETWORK, createNotification())

        requestBatteryOptimisationExemption()
        initializeNetworking()
        registerNetworkCallback()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        Timber.d("NetworkService onStartCommand")
        return START_STICKY
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onDestroy() {
        super.onDestroy()
        Timber.d("NetworkService destroyed")
        unregisterNetworkCallback()
        cleanup()
    }

    // ─────────────────────────────────────────────────────────
    //  Networking init / cleanup
    // ─────────────────────────────────────────────────────────

    private fun initializeNetworking() {
        serviceScope.launch {
            val deviceId   = preferencesManager.getDeviceUuid()
            val deviceName = preferencesManager.getDeviceName()
            val profileImage = preferencesManager.getProfileImage()

            // BUG FIX: ConnectionManager.start() now returns the ACTUAL bound port
            // (previously it returned the requested port before the socket was bound,
            // so presenceManager and NSD were registering port 0).
            // UPDATE: It is now a suspend function.
            val tcpPort = connectionManager.start(Constants.TCP_PORT)
            Timber.d("TCP Server bound on port $tcpPort")

            discoveryManager.registerService(deviceId, deviceName, profileImage, tcpPort)

            // BUG FIX: presenceManager.start() broadcasts a heartbeat immediately
            // so peers learn our new IP within seconds of reconnection.
            presenceManager.start(tcpPort)

            Timber.d("Networking stack initialised (port=$tcpPort)")
        }
    }

    private fun cleanup() {
        presenceManager.stop()
        connectionManager.stop()
        discoveryManager.cleanup()
    }

    // ─────────────────────────────────────────────────────────
    //  Battery optimisation exemption
    // ─────────────────────────────────────────────────────────

    private fun requestBatteryOptimisationExemption() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.M) return
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        if (pm.isIgnoringBatteryOptimizations(packageName)) return
        try {
            startActivity(
                Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS).apply {
                    data = Uri.parse("package:$packageName")
                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                }
            )
        } catch (e: Exception) {
            Timber.e(e, "Failed to request battery optimisation exemption")
        }
    }

    // ─────────────────────────────────────────────────────────
    //  Network change callback (BUG FIX #1 core)
    // ─────────────────────────────────────────────────────────

    private fun registerNetworkCallback() {
        val cm = getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager

        // Include both WiFi and Ethernet transports so this also works on
        // devices that hand-off between WiFi and tethered ethernet.
        val request = NetworkRequest.Builder()
            .addTransportType(NetworkCapabilities.TRANSPORT_WIFI)
            .addTransportType(NetworkCapabilities.TRANSPORT_ETHERNET)
            .build()

        networkCallback = object : ConnectivityManager.NetworkCallback() {

            /**
             * Fired when a new network interface becomes available (WiFi reconnect,
             * airplane-mode off, etc.).
             */
            override fun onAvailable(network: Network) {
                Timber.d("Network available — scheduling stack restart")
                scheduleRestart()
            }

            /**
             * Fired when the IP address changes on an existing interface
             * (DHCP renewal without a full disconnect).  This is the case that
             * previously caused a permanent breakage: the device kept the old
             * TCP server bound to the superseded IP and peers could no longer
             * reach it.
             */
            override fun onLinkPropertiesChanged(
                network: Network,
                linkProperties: LinkProperties
            ) {
                Timber.d("Link properties changed (IP may have changed) — scheduling stack restart")
                scheduleRestart()
            }

            /**
             * Fired when the network is lost.  We do NOT restart here; the
             * cleanup job inside PresenceManager will time-out peers that stop
             * sending heartbeats.  Restarting on loss would tear down and
             * re-bind while there is no interface available, which always fails.
             */
            override fun onLost(network: Network) {
                Timber.d("Network lost — presence timeout will handle offline detection")
            }
        }

        try {
            cm.registerNetworkCallback(request, networkCallback!!)
        } catch (e: Exception) {
            Timber.e(e, "Failed to register NetworkCallback")
        }
    }

    private fun unregisterNetworkCallback() {
        networkCallback?.let {
            try {
                (getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager)
                    .unregisterNetworkCallback(it)
            } catch (_: Exception) { }
        }
        networkCallback = null
    }

    /**
     * BUG FIX #1 — debounced full-stack restart.
     *
     * Steps:
     *   1. Tear down — closes UDP sockets, TCP server, NSD registration.
     *   2. Wait 800 ms so the OS finishes bringing the new interface up and
     *      the correct local IP is visible from InetAddress.
     *   3. Re-initialise — ConnectionManager binds a fresh TCP server on the
     *      new interface; PresenceManager starts broadcasting with the new IP
     *      immediately so paired peers update their UserDao rows within one
     *      heartbeat cycle (~5 s).
     */
    private fun scheduleRestart() {
        if (isRestarting) {
            Timber.d("scheduleRestart: already in progress — ignoring duplicate callback")
            return
        }
        serviceScope.launch {
            isRestarting = true
            try {
                Timber.d("Restarting network stack after connectivity change…")

                cleanup()          // tear down old sockets / NSD / UDP broadcaster

                delay(800)         // let the OS raise the new interface

                initializeNetworking()   // fresh TCP server + NSD + heartbeat

                Timber.d("Network stack restarted successfully")
            } catch (e: Exception) {
                Timber.e(e, "Error during network stack restart")
            } finally {
                isRestarting = false
            }
        }
    }

    // ─────────────────────────────────────────────────────────
    //  Foreground notification
    // ─────────────────────────────────────────────────────────

    private fun createNotification(): Notification {
        val pi = PendingIntent.getActivity(
            this, 0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_IMMUTABLE
        )
        return NotificationCompat.Builder(this, IPPhoneApp.CHANNEL_NETWORK_SERVICE)
            .setContentTitle("WiFi Calling")
            .setContentText("Connected and listening for nearby devices")
            .setSmallIcon(R.drawable.ic_notification)
            .setContentIntent(pi)
            .setOngoing(true)
            .setPriority(NotificationCompat.PRIORITY_LOW)
            .build()
    }
}

