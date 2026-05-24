package com.ipphone.network.discovery

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import com.ipphone.domain.model.DeviceInfo
import com.ipphone.utils.Constants
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.update
import timber.log.Timber
import java.net.InetAddress
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.atomic.AtomicBoolean
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class DiscoveryManager @Inject constructor(
    @ApplicationContext private val context: Context
) {
    private val nsdManager: NsdManager =
        context.getSystemService(Context.NSD_SERVICE) as NsdManager

    private val _discoveredDevices = MutableStateFlow<Map<String, DiscoveredDevice>>(emptyMap())
    val discoveredDevices: StateFlow<Map<String, DiscoveredDevice>> = _discoveredDevices.asStateFlow()

    private val _isDiscovering = MutableStateFlow(false)
    val isDiscovering: StateFlow<Boolean> = _isDiscovering.asStateFlow()

    private val _discoveryProgress = MutableStateFlow(0f)
    val discoveryProgress: StateFlow<Float> = _discoveryProgress.asStateFlow()

    private val _isRegistered = MutableStateFlow(false)
    val isRegistered: StateFlow<Boolean> = _isRegistered.asStateFlow()

    private var discoveryListener: NsdManager.DiscoveryListener? = null
    private var registrationListener: NsdManager.RegistrationListener? = null
    private var registeredServiceName: String? = null

    /**
     * FIX Issue 7: NsdManager.resolveService() only allows ONE active resolution at a time
     * on Android < 10. Calling it concurrently throws IllegalArgumentException:
     * "listener already in use". We queue pending resolve requests and process them
     * sequentially using a simple flag + queue.
     */
    private val resolveQueue   = LinkedBlockingQueue<NsdServiceInfo>()
    private val isResolving    = AtomicBoolean(false)

    data class DiscoveredDevice(
        val serviceName: String,
        val serviceType: String,
        val host: InetAddress?,
        val port: Int,
        val deviceId: String?,
        val deviceName: String?,
        val profileImage: String? = null,
        val resolvedAt: Long = System.currentTimeMillis()
    )

    fun registerService(deviceId: String, deviceName: String, profileImage: String?, port: Int) {
        if (_isRegistered.value) {
            Timber.d("Service already registered")
            return
        }

        val serviceInfo = NsdServiceInfo().apply {
            serviceName = "${Constants.SERVICE_NAME}_$deviceId"
            serviceType = Constants.SERVICE_TYPE
            setPort(port)
            setAttribute("deviceId", deviceId)
            val safeDeviceName = if (deviceName.length > 32) deviceName.take(32) else deviceName
            setAttribute("deviceName", safeDeviceName)
            // No profile image here - it's too big for NSD
        }

        registrationListener = object : NsdManager.RegistrationListener {
            override fun onServiceRegistered(info: NsdServiceInfo) {
                registeredServiceName = info.serviceName
                _isRegistered.value = true
                Timber.d("Service registered: ${info.serviceName}")
            }

            override fun onRegistrationFailed(info: NsdServiceInfo, errorCode: Int) {
                _isRegistered.value = false
                Timber.e("Registration failed: $errorCode")
            }

            override fun onServiceUnregistered(info: NsdServiceInfo) {
                _isRegistered.value = false
                Timber.d("Service unregistered: ${info.serviceName}")
            }

            override fun onUnregistrationFailed(info: NsdServiceInfo, errorCode: Int) {
                Timber.e("Unregistration failed: $errorCode")
            }
        }

        try {
            nsdManager.registerService(
                serviceInfo,
                NsdManager.PROTOCOL_DNS_SD,
                registrationListener
            )
        } catch (e: Exception) {
            Timber.e(e, "Failed to register service")
        }
    }

    fun unregisterService() {
        registrationListener?.let {
            try { nsdManager.unregisterService(it) } catch (e: Exception) {
                Timber.e(e, "Failed to unregister service")
            }
        }
        registrationListener = null
        _isRegistered.value  = false
    }

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main)
    private var progressJob: kotlinx.coroutines.Job? = null

    fun startDiscovery(durationMs: Long = 10000L) {
        if (_isDiscovering.value) {
            Timber.d("Discovery already running")
            return
        }

        discoveryListener = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(serviceType: String) {
                _isDiscovering.value = true
                Timber.d("Discovery started for: $serviceType")

                // Start progress simulation
                progressJob?.cancel()
                progressJob = scope.launch {
                    val startTime = System.currentTimeMillis()
                    while (System.currentTimeMillis() - startTime < durationMs) {
                        val progress = (System.currentTimeMillis() - startTime).toFloat() / durationMs
                        _discoveryProgress.value = progress.coerceIn(0f, 1f)
                        delay(100)
                    }
                    _discoveryProgress.value = 1f
                    stopDiscovery()
                }
            }

            override fun onDiscoveryStopped(serviceType: String) {
                _isDiscovering.value = false
                _discoveryProgress.value = 0f
                Timber.d("Discovery stopped for: $serviceType")
            }

            override fun onServiceFound(serviceInfo: NsdServiceInfo) {
                Timber.d("Service found: ${serviceInfo.serviceName}")
                if (serviceInfo.serviceName == registeredServiceName) return
                resolveService(serviceInfo)
            }

            override fun onServiceLost(serviceInfo: NsdServiceInfo) {
                Timber.d("Service lost: ${serviceInfo.serviceName}")
                _discoveredDevices.update { current ->
                    current.filterValues { it.serviceName != serviceInfo.serviceName }
                }
            }

            override fun onStartDiscoveryFailed(serviceType: String, errorCode: Int) {
                _isDiscovering.value = false
                Timber.e("Start discovery failed: $errorCode")
                stopDiscovery()
            }

            override fun onStopDiscoveryFailed(serviceType: String, errorCode: Int) {
                Timber.e("Stop discovery failed: $errorCode")
            }
        }

        try {
            nsdManager.discoverServices(
                Constants.SERVICE_TYPE,
                NsdManager.PROTOCOL_DNS_SD,
                discoveryListener
            )
        } catch (e: Exception) {
            Timber.e(e, "Failed to start discovery")
        }
    }

    fun stopDiscovery() {
        progressJob?.cancel()
        progressJob = null
        discoveryListener?.let {
            try { nsdManager.stopServiceDiscovery(it) } catch (e: Exception) {
                Timber.e(e, "Failed to stop discovery")
            }
        }
        discoveryListener    = null
        _isDiscovering.value = false
    }

    /**
     * FIX Issue 7: Queue resolve requests and process them one at a time.
     *
     * NsdManager on older Android versions throws if resolveService is called while
     * another resolution is in progress. We enqueue the request and only start the
     * next resolution after the current one completes (success or failure).
     */
    private fun resolveService(serviceInfo: NsdServiceInfo) {
        resolveQueue.offer(serviceInfo)
        drainResolveQueue()
    }

    private fun drainResolveQueue() {
        // Only one resolution active at a time
        if (!isResolving.compareAndSet(false, true)) return

        val next = resolveQueue.poll()
        if (next == null) {
            isResolving.set(false)
            return
        }

        val listener = object : NsdManager.ResolveListener {
            override fun onResolveFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {
                Timber.e("Resolve failed for ${serviceInfo.serviceName}: $errorCode")
                isResolving.set(false)
                drainResolveQueue()   // try next in queue
            }

            override fun onServiceResolved(resolvedInfo: NsdServiceInfo) {
                Timber.d("Service resolved: ${resolvedInfo.serviceName} at ${resolvedInfo.host}:${resolvedInfo.port}")

                val deviceId   = resolvedInfo.attributes["deviceId"]?.let { String(it) }
                val deviceName = resolvedInfo.attributes["deviceName"]?.let { String(it) }
                // profileImage is too big for NSD
                val profileImage: String? = null

                if (deviceId == null) {
                    Timber.w("Resolved service ${resolvedInfo.serviceName} has no deviceId attribute; skipping")
                    isResolving.set(false)
                    drainResolveQueue()
                    return
                }

                val device = DiscoveredDevice(
                    serviceName = resolvedInfo.serviceName,
                    serviceType = resolvedInfo.serviceType,
                    host        = resolvedInfo.host,
                    port        = resolvedInfo.port,
                    deviceId    = deviceId,
                    deviceName  = deviceName,
                    profileImage = profileImage
                )

                _discoveredDevices.update { current ->
                    current + (deviceId to device)
                }

                isResolving.set(false)
                drainResolveQueue()   // try next in queue
            }
        }

        try {
            nsdManager.resolveService(next, listener)
        } catch (e: Exception) {
            Timber.e(e, "Failed to resolve service: ${next.serviceName}")
            isResolving.set(false)
            drainResolveQueue()
        }
    }

    fun clearDiscoveredDevices() {
        _discoveredDevices.value = emptyMap()
    }

    fun cleanup() {
        stopDiscovery()
        unregisterService()
        clearDiscoveredDevices()
        resolveQueue.clear()
    }
}
