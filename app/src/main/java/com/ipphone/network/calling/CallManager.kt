package com.ipphone.network.calling

import android.content.Context
import android.content.Intent
import android.media.AudioManager
import android.os.Build
import androidx.core.content.ContextCompat
import com.ipphone.service.CallService
import com.ipphone.data.local.datastore.PreferencesManager
import com.ipphone.domain.model.CallDirection
import com.ipphone.domain.model.CallLog
import com.ipphone.domain.model.CallStatus
import com.ipphone.domain.model.CallType
import com.ipphone.domain.repository.CallRepository
import com.ipphone.domain.repository.UserRepository
import com.ipphone.network.connection.ConnectionManager
import com.ipphone.network.protocol.*
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.webrtc.*
import org.webrtc.audio.JavaAudioDeviceModule
import timber.log.Timber
import java.util.UUID
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class CallManager @Inject constructor(
    @ApplicationContext private val context: Context,
    private val connectionManager: ConnectionManager,
    private val callRepository: CallRepository,
    private val userRepository: UserRepository,
    private val preferencesManager: PreferencesManager
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private val stateMutex = Mutex()

    private val _remoteVideoTrack = MutableStateFlow<VideoTrack?>(null)
    val remoteVideoTrack: StateFlow<VideoTrack?> = _remoteVideoTrack.asStateFlow()

    private val _localVideoTrackState = MutableStateFlow<VideoTrack?>(null)
    val localVideoTrack: StateFlow<VideoTrack?> = _localVideoTrackState.asStateFlow()

    private var peerConnectionFactory: PeerConnectionFactory? = null
    private var peerConnection: PeerConnection? = null
    private var localAudioTrack: AudioTrack? = null
    private var localVideoTrackProperty: VideoTrack? = null
    private var localVideoSource: VideoSource? = null
    private var videoCapturer: VideoCapturer? = null
    private var surfaceTextureHelper: SurfaceTextureHelper? = null

    private var eglBase: EglBase? = null

    private val _callState = MutableStateFlow<CallState>(CallState.Idle)
    val callState: StateFlow<CallState> = _callState.asStateFlow()

    private val _callEvents = MutableSharedFlow<CallEvent>(extraBufferCapacity = 8)
    val callEvents: SharedFlow<CallEvent> = _callEvents.asSharedFlow()

    var currentCallId: String? = null
    var currentPeerId: String? = null
    var currentCallType: CallType? = null
        private set
    private var callStartTime: Long? = null
    private var ringTimeoutJob: Job? = null
    private var durationTrackingJob: Job? = null

    @Volatile private var isCleanedUp = false

    private val iceCandidateQueue = mutableListOf<IceCandidate>()
    private var isRemoteDescriptionSet = false

    private val audioManager: AudioManager =
        context.getSystemService(Context.AUDIO_SERVICE) as AudioManager

    sealed class CallState {
        object Idle : CallState()
        data class Outgoing(val peerId: String, val callType: CallType) : CallState()
        data class Incoming(
            val callId: String,
            val peerId: String,
            val peerName: String,
            val callType: CallType
        ) : CallState()
        data class Connecting(val peerId: String, val callType: CallType) : CallState()
        data class Connected(val peerId: String, val callType: CallType, val startTime: Long) :
            CallState()
        data class Ended(val reason: String) : CallState()
    }

    sealed class CallEvent {
        data class IncomingCall(
            val callId: String,
            val peerId: String,
            val peerName: String,
            val callType: CallType
        ) : CallEvent()
        data class CallAccepted(val callId: String) : CallEvent()
        data class CallRejected(val callId: String, val reason: String) : CallEvent()
        data class CallEnded(val callId: String, val reason: String, val duration: Long) :
            CallEvent()
        data class CallFailed(val callId: String, val error: String) : CallEvent()
        data class RemoteVideoTrack(val videoTrack: VideoTrack) : CallEvent()
        data class LocalVideoTrack(val videoTrack: VideoTrack?) : CallEvent()
        data class CallMissed(val callId: String) : CallEvent()
    }

    init {
        initializeWebRTC()
        observeIncomingMessages()
    }

    private fun initializeWebRTC() {
        try {
            eglBase = EglBase.create()

            val options = PeerConnectionFactory.InitializationOptions.builder(context)
                .setEnableInternalTracer(true)
                .setFieldTrials("WebRTC-H264HighProfile/Enabled/")
                .createInitializationOptions()

            PeerConnectionFactory.initialize(options)

            val encoderFactory = DefaultVideoEncoderFactory(
                eglBase?.eglBaseContext,
                true,
                true
            )
            val decoderFactory = DefaultVideoDecoderFactory(eglBase?.eglBaseContext)

            val audioDeviceModule = JavaAudioDeviceModule.builder(context)
                .setUseHardwareAcousticEchoCanceler(true)
                .setUseHardwareNoiseSuppressor(true)
                .createAudioDeviceModule()

            peerConnectionFactory = PeerConnectionFactory.builder()
                .setOptions(PeerConnectionFactory.Options().apply {
                    disableEncryption = false
                    disableNetworkMonitor = false
                })
                .setAudioDeviceModule(audioDeviceModule)
                .setVideoEncoderFactory(encoderFactory)
                .setVideoDecoderFactory(decoderFactory)
                .createPeerConnectionFactory()

            Timber.d("WebRTC initialized successfully")
        } catch (e: Exception) {
            Timber.e(e, "Failed to initialize WebRTC")
        }
    }

    private fun observeIncomingMessages() {
        scope.launch {
            connectionManager.incomingMessages.collect { (senderId, message) ->
                handleIncomingMessage(senderId, message)
            }
        }
    }

    private suspend fun handleIncomingMessage(senderId: String, message: ProtocolMessage) {
        when (message) {
            is CallOfferMessage -> handleCallOffer(senderId, message)
            is CallAnswerMessage -> handleCallAnswer(senderId, message)
            is IceCandidateMessage -> handleIceCandidate(senderId, message)
            is CallEndMessage -> handleCallEnd(senderId, message)
            else -> {}
        }
    }

    // ============ OUTGOING CALL ============

    suspend fun startCall(peerId: String, callType: CallType): String {
        val myId = preferencesManager.getDeviceUuid()
        if (peerId == myId) throw IllegalArgumentException("Cannot call yourself")

        val current = _callState.value
        if (current !is CallState.Idle && current !is CallState.Ended) {
            throw IllegalStateException("Already in a call")
        }

        val callId = UUID.randomUUID().toString()

        // FIX Issue 2: Resolve IP address to real UUID before doing anything.
        // This ensures calls dialled by IP always use the UUID entry that
        // was created when the device was discovered via NSD / heartbeat.
        val resolvedPeerId = resolveToUuid(peerId)
        Timber.d("startCall: $peerId resolved to $resolvedPeerId")

        stateMutex.withLock {
            cleanup()
            isCleanedUp = false
            currentCallId = callId
            currentPeerId = resolvedPeerId
            currentCallType = callType
            isRemoteDescriptionSet = false
            iceCandidateQueue.clear()
        }

        audioManager.mode = AudioManager.MODE_IN_COMMUNICATION
        audioManager.isSpeakerphoneOn = (callType == CallType.VIDEO)

        _callState.value = CallState.Outgoing(resolvedPeerId, callType)

        var user = userRepository.getUserByIdOnce(resolvedPeerId)

        if (user == null) {
            val newUser = com.ipphone.domain.model.User(
                uuid = resolvedPeerId,
                deviceName = if (resolvedPeerId.matches(Regex("""^(\d{1,3}\.){3}\d{1,3}$""")))
                    resolvedPeerId else "Unknown Device",
                pairingState = com.ipphone.domain.model.PairingState.NONE
            )
            userRepository.saveUser(newUser)
            user = newUser
            Timber.d("Inserted placeholder user for outgoing call: $resolvedPeerId")
        }

        val callLog = CallLog(
            id = callId,
            peerId = resolvedPeerId,
            peerName = user.deviceName,
            peerImage = user.profileImage,
            callType = callType,
            direction = CallDirection.OUTGOING,
            status = CallStatus.RINGING
        )
        callRepository.saveCallLog(callLog)

        try {
            createPeerConnection(resolvedPeerId)
            addLocalTracks()
            createOffer(callId, resolvedPeerId, callType)
            startRingTimeout(callId)
        } catch (e: Exception) {
            Timber.e(e, "Failed to initiate call")
            endCall("User not available")
        }

        return callId
    }

    /**
     * FIX Issue 2 & 3: Resolve an IP string to its canonical UUID.
     *
     * Priority order:
     *   1. Already a UUID (not an IP) → return as-is.
     *   2. IP found in UserDao → return that user's UUID.
     *   3. IP not in DB yet → return the IP (connection handshake will resolve it).
     */
    private suspend fun resolveToUuid(deviceId: String): String {
        if (!deviceId.matches(Regex("""^(\d{1,3}\.){3}\d{1,3}$"""))) {
            return deviceId // Already a UUID
        }
        return try {
            userRepository.getUserByIp(deviceId)?.uuid ?: deviceId
        } catch (e: Exception) {
            Timber.e(e, "resolveToUuid failed for $deviceId")
            deviceId
        }
    }

    private fun startRingTimeout(callId: String) {
        ringTimeoutJob?.cancel()
        ringTimeoutJob = scope.launch {
            delay(60_000)
            if (_callState.value is CallState.Outgoing && currentCallId == callId) {
                Timber.d("Call $callId timed out - marking as MISSED")
                endCall("No answer")
            }
        }
    }

    private fun createPeerConnection(peerId: String) {
        val iceServers = listOf(
            PeerConnection.IceServer.builder("stun:stun.l.google.com:19302").createIceServer()
        )

        val rtcConfig = PeerConnection.RTCConfiguration(iceServers).apply {
            sdpSemantics = PeerConnection.SdpSemantics.UNIFIED_PLAN
            continualGatheringPolicy = PeerConnection.ContinualGatheringPolicy.GATHER_CONTINUALLY
        }

        val observer = object : PeerConnection.Observer {
            override fun onSignalingChange(state: PeerConnection.SignalingState?) {
                Timber.d("Signaling state: $state")
            }

            override fun onIceConnectionChange(state: PeerConnection.IceConnectionState?) {
                Timber.d("ICE connection state: $state")
                scope.launch {
                    when (state) {
                        PeerConnection.IceConnectionState.CONNECTED -> {
                            ringTimeoutJob?.cancel()
                            val startTime = System.currentTimeMillis()
                            callStartTime = startTime
                            _callState.value = CallState.Connected(
                                peerId = currentPeerId ?: "",
                                callType = currentCallType ?: CallType.AUDIO,
                                startTime = startTime
                            )
                            currentCallId?.let { callId ->
                                callRepository.updateCallStatus(
                                    callId,
                                    CallStatus.CONNECTED.name,
                                    startTime,
                                    0
                                )
                            }
                            startDurationTracking(startTime)
                        }
                        PeerConnection.IceConnectionState.DISCONNECTED -> {
                            Timber.w("ICE disconnected")
                        }
                        PeerConnection.IceConnectionState.FAILED -> {
                            Timber.e("ICE connection failed")
                            endCall("Connection failed")
                        }
                        PeerConnection.IceConnectionState.CLOSED -> {
                            Timber.d("ICE connection closed")
                        }
                        else -> {}
                    }
                }
            }

            override fun onIceConnectionReceivingChange(receiving: Boolean) {}
            override fun onIceGatheringChange(state: PeerConnection.IceGatheringState?) {
                Timber.d("ICE gathering state: $state")
            }

            override fun onIceCandidate(candidate: IceCandidate?) {
                candidate?.let {
                    scope.launch { sendIceCandidate(it) }
                }
            }

            override fun onAddStream(stream: MediaStream?) {}
            override fun onRemoveStream(stream: MediaStream?) {}
            override fun onDataChannel(dataChannel: DataChannel?) {}
            override fun onRenegotiationNeeded() {}
            override fun onAddTrack(receiver: RtpReceiver?, mediaStreams: Array<MediaStream>?) {}

            override fun onTrack(transceiver: RtpTransceiver?) {
                val track = transceiver?.receiver?.track()
                Timber.d("onTrack: kind=${track?.kind()}, id=${track?.id()}")

                if (track is VideoTrack) {
                    Timber.d("Remote video track received: ${track.id()}")
                    track.setEnabled(true)
                    _remoteVideoTrack.value = track
                    scope.launch { _callEvents.emit(CallEvent.RemoteVideoTrack(track)) }
                } else if (track is AudioTrack) {
                    Timber.d("Remote audio track received: ${track.id()}")
                    track.setEnabled(true)
                }
            }

            override fun onIceCandidatesRemoved(candidates: Array<out IceCandidate>?) {}
        }

        peerConnection = peerConnectionFactory?.createPeerConnection(rtcConfig, observer)
    }

    private fun addLocalTracks() {
        try {
            if (localAudioTrack != null) {
                Timber.d("Local audio track already exists, skipping addLocalTracks")
                return
            }

            val audioConstraints = MediaConstraints()
            localAudioTrack = peerConnectionFactory
                ?.createAudioTrack("audio0",
                    peerConnectionFactory?.createAudioSource(audioConstraints))
            localAudioTrack?.let { track ->
                peerConnection?.addTrack(track, listOf("stream0"))
            }

            if (currentCallType == CallType.VIDEO) {
                surfaceTextureHelper = SurfaceTextureHelper.create("CaptureThread", eglBase?.eglBaseContext)
                localVideoSource = peerConnectionFactory?.createVideoSource(false)
                videoCapturer = createVideoCapturer()

                videoCapturer?.let { capturer ->
                    surfaceTextureHelper?.let { helper ->
                        capturer.initialize(helper, context, localVideoSource?.capturerObserver)
                        capturer.startCapture(1280, 720, 30)
                    }
                }

                localVideoTrackProperty = peerConnectionFactory
                    ?.createVideoTrack("video0", localVideoSource)
                localVideoTrackProperty?.let { track ->
                    _localVideoTrackState.value = track
                    peerConnection?.addTrack(track, listOf("stream0"))
                    scope.launch { _callEvents.emit(CallEvent.LocalVideoTrack(track)) }
                }
            }
        } catch (e: Exception) {
            Timber.e(e, "Error adding local tracks")
        }
    }

    private fun createVideoCapturer(): VideoCapturer? {
        return Camera2Enumerator(context).run {
            val deviceNames = deviceNames
            for (deviceName in deviceNames) {
                if (isFrontFacing(deviceName)) {
                    return Camera2Capturer(context, deviceName, null)
                }
            }
            for (deviceName in deviceNames) {
                if (!isFrontFacing(deviceName)) {
                    return Camera2Capturer(context, deviceName, null)
                }
            }
            null
        }
    }

    private fun createOffer(callId: String, peerId: String, callType: CallType) {
        val constraints = MediaConstraints().apply {
            mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveAudio", "true"))
            if (callType == CallType.VIDEO) {
                mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveVideo", "true"))
            }
        }

        peerConnection?.createOffer(object : SdpObserver {
            override fun onCreateSuccess(sdp: SessionDescription?) {
                sdp?.let {
                    peerConnection?.setLocalDescription(object : SdpObserver {
                        override fun onCreateSuccess(p0: SessionDescription?) {}
                        override fun onSetSuccess() {
                            scope.launch {
                                sendCallOffer(callId, peerId, callType, it.description)
                            }
                        }
                        override fun onCreateFailure(p0: String?) {}
                        override fun onSetFailure(p0: String?) {
                            Timber.e("Error setting local description: $p0")
                        }
                    }, it)
                }
            }
            override fun onCreateFailure(p0: String?) {
                Timber.e("Error creating offer: $p0")
            }
            override fun onSetSuccess() {}
            override fun onSetFailure(p0: String?) {}
        }, constraints)
    }

    private suspend fun sendCallOffer(callId: String, peerId: String, callType: CallType, sdp: String) {
        val myId = preferencesManager.getDeviceUuid()
        val message = CallOfferMessage(
            senderId = myId,
            callId = callId,
            callType = callType.name,
            sdpOffer = sdp
        )
        val sent = connectionManager.sendMessage(peerId, message)
        if (!sent) {
            Timber.e("Failed to send call offer to $peerId")
            endCall("User not available")
        }
    }

    private suspend fun handleCallOffer(senderId: String, offer: CallOfferMessage) {
        val current = _callState.value
        if (current !is CallState.Idle && current !is CallState.Ended) {
            Timber.d("Received call offer from $senderId while busy, rejecting with BUSY")
            sendCallAnswer(offer.callId, senderId, accepted = false, sdp = null, reason = "BUSY")
            return
        }

        Timber.d("Received call offer from $senderId (ID: ${offer.callId})")

        var user = userRepository.getUserByIdOnce(senderId)

        if (user == null) {
            val newUser = com.ipphone.domain.model.User(
                uuid = senderId,
                deviceName = senderId,
                pairingState = com.ipphone.domain.model.PairingState.NONE
            )
            userRepository.saveUser(newUser)
            user = newUser
            Timber.d("Inserted placeholder user for incoming call: $senderId")
        }

        val incomingCall = CallLog(
            id = offer.callId,
            peerId = senderId,
            peerName = user.deviceName,
            peerImage = user.profileImage,
            callType = CallType.valueOf(offer.callType),
            direction = CallDirection.INCOMING,
            status = CallStatus.RINGING
        )

        callRepository.saveCallLog(incomingCall)

        stateMutex.withLock {
            cleanup()
            isCleanedUp = false
            currentCallId = offer.callId
            currentPeerId = senderId
            currentCallType = CallType.valueOf(offer.callType)
            isRemoteDescriptionSet = false
            iceCandidateQueue.clear()
        }

        _callState.value = CallState.Incoming(
            callId = offer.callId,
            peerId = senderId,
            peerName = user.deviceName,
            callType = CallType.valueOf(offer.callType)
        )

        val intent = Intent(context, CallService::class.java).apply {
            action = CallService.ACTION_INCOMING_CALL_RING
            putExtra(CallService.EXTRA_CALL_ID, offer.callId)
            putExtra(CallService.EXTRA_PEER_NAME, user.deviceName)
            putExtra(CallService.EXTRA_CALL_TYPE, offer.callType)
        }
        try {
            ContextCompat.startForegroundService(context, intent)
        } catch (e: Exception) {
            Timber.e(e, "Failed to start CallService for incoming call")
        }

        createPeerConnection(senderId)

        peerConnection?.setRemoteDescription(object : SdpObserver {
            override fun onCreateSuccess(p0: SessionDescription?) {}
            override fun onSetSuccess() {
                isRemoteDescriptionSet = true
                scope.launch {
                    iceCandidateQueue.forEach { candidate ->
                        peerConnection?.addIceCandidate(candidate)
                    }
                    iceCandidateQueue.clear()
                }
            }
            override fun onCreateFailure(p0: String?) {}
            override fun onSetFailure(p0: String?) {
                Timber.e("Error setting remote description: $p0")
            }
        }, SessionDescription(SessionDescription.Type.OFFER, offer.sdpOffer))

        _callEvents.emit(
            CallEvent.IncomingCall(
                callId = offer.callId,
                peerId = senderId,
                peerName = user.deviceName,
                callType = CallType.valueOf(offer.callType)
            )
        )
    }

    suspend fun acceptCall() {
        ringTimeoutJob?.cancel()

        stateMutex.withLock {
            audioManager.mode = AudioManager.MODE_IN_COMMUNICATION
            audioManager.isSpeakerphoneOn = (currentCallType == CallType.VIDEO)
        }

        addLocalTracks()
        _callState.value = CallState.Connecting(
            peerId = currentPeerId ?: "",
            callType = currentCallType ?: CallType.AUDIO
        )

        val constraints = MediaConstraints().apply {
            mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveAudio", "true"))
            if (currentCallType == CallType.VIDEO) {
                mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveVideo", "true"))
            }
        }

        peerConnection?.createAnswer(object : SdpObserver {
            override fun onCreateSuccess(sdp: SessionDescription?) {
                sdp?.let {
                    peerConnection?.setLocalDescription(object : SdpObserver {
                        override fun onCreateSuccess(p0: SessionDescription?) {}
                        override fun onSetSuccess() {
                            scope.launch {
                                val callId = currentCallId
                                val peerId = currentPeerId
                                if (callId != null && peerId != null) {
                                    sendCallAnswer(callId, peerId, true, it.description)
                                }
                            }
                        }
                        override fun onCreateFailure(p0: String?) {}
                        override fun onSetFailure(p0: String?) {
                            Timber.e("Error setting local description: $p0")
                        }
                    }, it)
                }
            }
            override fun onCreateFailure(p0: String?) {
                Timber.e("Error creating answer: $p0")
            }
            override fun onSetSuccess() {}
            override fun onSetFailure(p0: String?) {}
        }, constraints)

        currentCallId?.let { callId ->
            callRepository.updateCallStatus(
                callId,
                CallStatus.CONNECTING.name,
                System.currentTimeMillis(),
                0
            )
        }

        _callEvents.emit(CallEvent.CallAccepted(currentCallId ?: ""))
    }

    suspend fun rejectCall() {
        _callEvents.emit(CallEvent.CallRejected(currentCallId ?: "", "User rejected"))
        endCall("REJECTED")
    }

    private suspend fun sendCallAnswer(
        callId: String,
        peerId: String,
        accepted: Boolean,
        sdp: String?,
        reason: String? = null
    ) {
        val myId = preferencesManager.getDeviceUuid()
        val message = CallAnswerMessage(
            senderId = myId,
            callId = callId,
            accepted = accepted,
            sdpAnswer = sdp,
            reason = reason ?: if (accepted) null else "REJECTED"
        )
        val sent = connectionManager.sendMessage(peerId, message)
        if (!sent) {
            Timber.e("Failed to send call answer for $callId")
        }
    }

    private suspend fun handleCallAnswer(senderId: String, answer: CallAnswerMessage) {
        if (answer.callId != currentCallId) return

        if (!answer.accepted) {
            Timber.d("Call rejected by $senderId: ${answer.reason}")
            endCall(answer.reason ?: "REJECTED", notifyPeer = false)
            return
        }

        Timber.d("Call accepted by $senderId")

        peerConnection?.setRemoteDescription(object : SdpObserver {
            override fun onCreateSuccess(p0: SessionDescription?) {}
            override fun onSetSuccess() {
                isRemoteDescriptionSet = true
                scope.launch {
                    iceCandidateQueue.forEach { candidate ->
                        peerConnection?.addIceCandidate(candidate)
                    }
                    iceCandidateQueue.clear()
                }
            }
            override fun onCreateFailure(p0: String?) {}
            override fun onSetFailure(p0: String?) {
                Timber.e("Error setting remote description: $p0")
            }
        }, SessionDescription(SessionDescription.Type.ANSWER, answer.sdpAnswer))
    }

    private suspend fun handleIceCandidate(senderId: String, message: IceCandidateMessage) {
        if (message.callId != currentCallId) return

        val candidate = IceCandidate(
            message.sdpMid,
            message.sdpMLineIndex,
            message.candidate
        )

        if (isRemoteDescriptionSet) {
            peerConnection?.addIceCandidate(candidate)
        } else {
            iceCandidateQueue.add(candidate)
        }
    }

    private suspend fun sendIceCandidate(candidate: IceCandidate) {
        currentPeerId?.let { peerId ->
            currentCallId?.let { callId ->
                val myId = preferencesManager.getDeviceUuid()
                val message = IceCandidateMessage(
                    senderId = myId,
                    callId = callId,
                    candidate = candidate.sdp,
                    sdpMid = candidate.sdpMid,
                    sdpMLineIndex = candidate.sdpMLineIndex
                )
                connectionManager.sendMessage(peerId, message)
            }
        }
    }

    private suspend fun handleCallEnd(senderId: String, message: CallEndMessage) {
        if (message.callId != currentCallId) return
        endCall(message.reason, notifyPeer = false)
    }

    suspend fun endCall(reason: String = "Call ended", notifyPeer: Boolean = true) {
        stateMutex.withLock {
            if (isCleanedUp) return
            isCleanedUp = true

            val peerId = currentPeerId
            val callId = currentCallId
            val startTime = callStartTime

            Timber.d("Ending call $callId with reason: $reason")

            if (notifyPeer && peerId != null && callId != null) {
                val myId = preferencesManager.getDeviceUuid()
                val message = CallEndMessage(
                    senderId = myId,
                    callId = callId,
                    reason = reason
                )
                connectionManager.sendMessage(peerId, message)
            }

            if (callId != null) {
                val duration = startTime?.let {
                    (System.currentTimeMillis() - it) / 1000
                } ?: 0

                val status = when {
                    reason.equals("REJECTED", ignoreCase = true) ||
                            reason.equals("BUSY", ignoreCase = true) -> CallStatus.REJECTED
                    reason == "No answer" -> CallStatus.MISSED
                    reason == "User not available" -> CallStatus.FAILED
                    else -> CallStatus.ENDED
                }

                val event = when (status) {
                    CallStatus.REJECTED -> CallEvent.CallRejected(callId, reason)
                    CallStatus.MISSED -> CallEvent.CallMissed(callId)
                    else -> CallEvent.CallEnded(callId, reason, duration)
                }
                _callEvents.emit(event)

                callRepository.updateCallStatus(
                    callId,
                    status.name,
                    System.currentTimeMillis(),
                    duration
                )
            }

            cleanup()
        }

        _callState.value = CallState.Ended(reason)

        scope.launch {
            delay(1500)
            stateMutex.withLock {
                if (_callState.value is CallState.Ended && isCleanedUp) {
                    _callState.value = CallState.Idle
                }
            }
        }
    }

    private fun cleanup() {
        Timber.d("Cleaning up call state and resources")
        try {
            ringTimeoutJob?.cancel()
            ringTimeoutJob = null
            durationTrackingJob?.cancel()
            durationTrackingJob = null

            localAudioTrack?.dispose()
            localAudioTrack = null
            localVideoTrackProperty?.dispose()
            localVideoTrackProperty = null

            try { videoCapturer?.stopCapture() } catch (e: Exception) { }
            videoCapturer?.dispose()
            videoCapturer = null

            surfaceTextureHelper?.dispose()
            surfaceTextureHelper = null
            localVideoSource?.dispose()
            localVideoSource = null

            peerConnection?.dispose()
            peerConnection = null

            currentCallId = null
            currentPeerId = null
            callStartTime = null
            isRemoteDescriptionSet = false
            iceCandidateQueue.clear()
            _remoteVideoTrack.value = null
            _localVideoTrackState.value = null

            audioManager.mode = AudioManager.MODE_NORMAL
            audioManager.isSpeakerphoneOn = false
        } catch (e: Exception) {
            Timber.e(e, "Error during cleanup")
        }
    }

    fun toggleMute(): Boolean {
        val muted = localAudioTrack?.enabled() == true
        localAudioTrack?.setEnabled(!muted)
        return !muted
    }

    fun toggleSpeaker(): Boolean {
        val isSpeaker = !audioManager.isSpeakerphoneOn
        audioManager.isSpeakerphoneOn = isSpeaker
        return isSpeaker
    }

    fun toggleCamera(): Boolean {
        val isEnabled = localVideoTrackProperty?.enabled() == true
        localVideoTrackProperty?.setEnabled(!isEnabled)
        return !isEnabled
    }

    fun switchCamera() {
        videoCapturer?.let {
            if (it is Camera2Capturer) {
                it.switchCamera(null)
            }
        }
    }

    fun getEglBase(): EglBase? = eglBase

    private fun startDurationTracking(startTime: Long) {
        durationTrackingJob?.cancel()
        durationTrackingJob = scope.launch {
            while (true) {
                delay(1000)
            }
        }
    }

    protected fun finalize() {
        cleanup()
    }
}