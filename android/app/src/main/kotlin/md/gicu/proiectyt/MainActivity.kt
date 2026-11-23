package md.gicu.proiectyt

import android.app.PictureInPictureParams
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.res.Configuration
import android.database.ContentObserver
import android.media.AudioAttributes
import android.media.AudioManager
import android.media.AudioPlaybackConfiguration
import android.net.wifi.WifiManager
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.os.PowerManager
import android.provider.Settings
import android.telephony.TelephonyManager
import android.util.Log
import android.util.Rational
import com.ryanheise.audioservice.AudioServiceActivity
import io.flutter.embedding.engine.FlutterEngine
import io.flutter.plugin.common.MethodChannel

class MainActivity : AudioServiceActivity() {
    private var autoPip = false
    private var pipChannel: MethodChannel? = null
    private var sysChannel: MethodChannel? = null
    private var wakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null

    private val audioManager by lazy {
        getSystemService(Context.AUDIO_SERVICE) as AudioManager
    }

    private var lastMusicVolume = -1
    private var lastCallActive = false
    private var lastExternalMedia = false
    private var sysReceiver: BroadcastReceiver? = null
    private var volumeObserver: ContentObserver? = null
    private var modeListener: Any? = null
    private var playbackCallback: Any? = null

    // Log în logcat ȘI în jurnalul din aplicație (Dart, tag KOTLIN).
    private fun nlog(msg: String) {
        Log.d("YTDIAG", "NATIVE $msg")
        try {
            sysChannel?.invokeMethod("nativeLog", msg)
        } catch (_: Exception) {
        }
    }

    private fun powerInfo(): String {
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        val sb = StringBuilder("interactive=${pm.isInteractive} powerSave=${pm.isPowerSaveMode}")
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
            sb.append(" doze=${pm.isDeviceIdleMode}")
            sb.append(" ignoringBattOpt=${pm.isIgnoringBatteryOptimizations(packageName)}")
        }
        return sb.toString()
    }

    override fun configureFlutterEngine(flutterEngine: FlutterEngine) {
        super.configureFlutterEngine(flutterEngine)
        val messenger = flutterEngine.dartExecutor.binaryMessenger

        pipChannel = MethodChannel(messenger, "pip").apply {
            setMethodCallHandler { call, result ->
                when (call.method) {
                    "auto" -> {
                        autoPip = call.arguments as? Boolean ?: false
                        applyParams()
                        result.success(null)
                    }
                    "enter" -> {
                        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                            enterPictureInPictureMode(params())
                        }
                        result.success(null)
                    }
                    else -> result.notImplemented()
                }
            }
        }

        MethodChannel(messenger, "netlock").setMethodCallHandler { call, result ->
            if (call.method == "set") {
                setNetLock(call.arguments as? Boolean ?: false)
                result.success(null)
            } else {
                result.notImplemented()
            }
        }

        sysChannel = MethodChannel(messenger, "sys_events").apply {
            setMethodCallHandler { call, result ->
                when (call.method) {
                    "isInCall" -> result.success(isCallActiveOrRinging())
                    "isScreenOn" -> result.success(isScreenOn())
                    "isExternalAudioPlaying" -> {
                        val ours = call.argument<Boolean>("ourPlaying") ?: false
                        result.success(isExternalAudioPlaying(ours))
                    }
                    else -> result.notImplemented()
                }
            }
        }

        startSystemWatchers()
    }

    private fun isCallActiveOrRinging(): Boolean {
        val m = audioManager.mode
        return m == AudioManager.MODE_RINGTONE ||
                m == AudioManager.MODE_IN_CALL ||
                m == AudioManager.MODE_IN_COMMUNICATION
    }

    private fun isScreenOn(): Boolean {
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        return pm.isInteractive
    }

    private fun isExternalAudioPlaying(ourPlaying: Boolean): Boolean {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return false
        val media = audioManager.activePlaybackConfigurations.count {
            it.audioAttributes.usage == AudioAttributes.USAGE_MEDIA
        }
        val result = media > (if (ourPlaying) 1 else 0)
        nlog("isExternalAudioPlaying ours=$ourPlaying media=$media -> $result")
        return result
    }

    private fun notifyCallState(active: Boolean) {
        if (active == lastCallActive) return
        lastCallActive = active
        nlog("callState -> $active (audioMode=${audioManager.mode})")
        sysChannel?.invokeMethod("callState", active)
    }

    private fun onMusicVolumeChanged() {
        val cur = audioManager.getStreamVolume(AudioManager.STREAM_MUSIC)
        val prev = lastMusicVolume
        lastMusicVolume = cur
        if (cur == 0 && prev > 0) {
            nlog("volume lowered to 0 (prev=$prev)")
            sysChannel?.invokeMethod("volumeZero", null)
        }
    }

    private fun startSystemWatchers() {
        stopSystemWatchers()
        lastMusicVolume = audioManager.getStreamVolume(AudioManager.STREAM_MUSIC)
        lastCallActive = isCallActiveOrRinging()

        val receiver = object : BroadcastReceiver() {
            override fun onReceive(context: Context?, intent: Intent?) {
                when (intent?.action) {
                    "android.media.VOLUME_CHANGED_ACTION" -> {
                        val stream = intent.getIntExtra(
                            "android.media.EXTRA_VOLUME_STREAM_TYPE",
                            AudioManager.STREAM_MUSIC
                        )
                        if (stream == AudioManager.STREAM_MUSIC) {
                            onMusicVolumeChanged()
                        }
                    }
                    TelephonyManager.ACTION_PHONE_STATE_CHANGED -> {
                        val state = intent.getStringExtra(TelephonyManager.EXTRA_STATE)
                        if (state == TelephonyManager.EXTRA_STATE_RINGING ||
                            state == TelephonyManager.EXTRA_STATE_OFFHOOK
                        ) {
                            notifyCallState(true)
                        } else if (state == TelephonyManager.EXTRA_STATE_IDLE) {
                            notifyCallState(isCallActiveOrRinging())
                        }
                    }
                    Intent.ACTION_SCREEN_ON -> {
                        nlog("screen ON ${powerInfo()}")
                        sysChannel?.invokeMethod("screenState", true)
                    }
                    Intent.ACTION_SCREEN_OFF -> {
                        nlog("screen OFF ${powerInfo()}")
                        sysChannel?.invokeMethod("screenState", false)
                    }
                    PowerManager.ACTION_DEVICE_IDLE_MODE_CHANGED,
                    PowerManager.ACTION_POWER_SAVE_MODE_CHANGED ->
                        nlog("power ${intent?.action} ${powerInfo()}")
                }
            }
        }
        sysReceiver = receiver

        val filter = IntentFilter().apply {
            addAction("android.media.VOLUME_CHANGED_ACTION")
            addAction(TelephonyManager.ACTION_PHONE_STATE_CHANGED)
            addAction(Intent.ACTION_SCREEN_ON)
            addAction(Intent.ACTION_SCREEN_OFF)
            addAction(PowerManager.ACTION_DEVICE_IDLE_MODE_CHANGED)
            addAction(PowerManager.ACTION_POWER_SAVE_MODE_CHANGED)
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            registerReceiver(receiver, filter, Context.RECEIVER_EXPORTED)
        } else {
            registerReceiver(receiver, filter)
        }

        val observer = object : ContentObserver(Handler(Looper.getMainLooper())) {
            override fun onChange(selfChange: Boolean) {
                onMusicVolumeChanged()
            }
        }
        volumeObserver = observer
        contentResolver.registerContentObserver(
            Settings.System.CONTENT_URI,
            true,
            observer
        )

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            val listener = AudioManager.OnModeChangedListener { mode ->
                val active = mode == AudioManager.MODE_RINGTONE ||
                        mode == AudioManager.MODE_IN_CALL ||
                        mode == AudioManager.MODE_IN_COMMUNICATION
                notifyCallState(active)
            }
            modeListener = listener
            audioManager.addOnModeChangedListener(mainExecutor, listener)
        }

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val cb = object : AudioManager.AudioPlaybackCallback() {
                override fun onPlaybackConfigChanged(configs: List<AudioPlaybackConfiguration>) {
                    val mediaCount = configs.count {
                        it.audioAttributes.usage == AudioAttributes.USAGE_MEDIA
                    }
                    val externalActive = mediaCount >= 2
                    nlog("playbackConfigs total=${configs.size} media=$mediaCount")
                    if (externalActive && !lastExternalMedia) {
                        nlog("externalMedia active (mediaCount=$mediaCount)")
                        sysChannel?.invokeMethod("externalMedia", null)
                    }
                    lastExternalMedia = externalActive
                }
            }
            playbackCallback = cb
            audioManager.registerAudioPlaybackCallback(cb, Handler(Looper.getMainLooper()))
        }
    }

    private fun stopSystemWatchers() {
        sysReceiver?.let {
            try {
                unregisterReceiver(it)
            } catch (_: Exception) {
            }
        }
        sysReceiver = null

        volumeObserver?.let {
            try {
                contentResolver.unregisterContentObserver(it)
            } catch (_: Exception) {
            }
        }
        volumeObserver = null

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            (modeListener as? AudioManager.OnModeChangedListener)?.let {
                try {
                    audioManager.removeOnModeChangedListener(it)
                } catch (_: Exception) {
                }
            }
        }
        modeListener = null

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            (playbackCallback as? AudioManager.AudioPlaybackCallback)?.let {
                try {
                    audioManager.unregisterAudioPlaybackCallback(it)
                } catch (_: Exception) {
                }
            }
        }
        playbackCallback = null
        lastExternalMedia = false
    }

    private fun setNetLock(enable: Boolean) {
        if (enable) {
            if (wakeLock == null) {
                val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
                wakeLock = pm.newWakeLock(
                    PowerManager.PARTIAL_WAKE_LOCK,
                    "proiectyt:audio_lock"
                ).apply {
                    setReferenceCounted(false)
                }
            }
            if (wakeLock?.isHeld == false) {
                wakeLock?.acquire()
            }

            if (wifiLock == null) {
                val wm = applicationContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
                val mode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                } else {
                    @Suppress("DEPRECATION")
                    WifiManager.WIFI_MODE_FULL_HIGH_PERF
                }
                wifiLock = wm.createWifiLock(mode, "proiectyt:wifi_lock").apply {
                    setReferenceCounted(false)
                }
            }
            if (wifiLock?.isHeld == false) {
                wifiLock?.acquire()
            }
        } else {
            if (wakeLock?.isHeld == true) {
                wakeLock?.release()
            }
            if (wifiLock?.isHeld == true) {
                wifiLock?.release()
            }
        }
        nlog("setNetLock($enable) wakeHeld=${wakeLock?.isHeld} wifiHeld=${wifiLock?.isHeld} ${powerInfo()}")
    }

    private fun params(): PictureInPictureParams {
        val b = PictureInPictureParams.Builder().setAspectRatio(Rational(16, 9))
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            b.setAutoEnterEnabled(autoPip)
        }
        return b.build()
    }

    private fun applyParams() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            setPictureInPictureParams(params())
        }
    }

    override fun onUserLeaveHint() {
        super.onUserLeaveHint()
        if (autoPip && Build.VERSION.SDK_INT >= Build.VERSION_CODES.O &&
            Build.VERSION.SDK_INT < Build.VERSION_CODES.S
        ) {
            enterPictureInPictureMode(params())
        }
    }

    override fun onPictureInPictureModeChanged(
        isInPictureInPictureMode: Boolean,
        newConfig: Configuration
    ) {
        super.onPictureInPictureModeChanged(isInPictureInPictureMode, newConfig)
        pipChannel?.invokeMethod("pip", isInPictureInPictureMode)
    }

    override fun onStart() {
        super.onStart()
        nlog("Activity onStart ${powerInfo()}")
    }

    override fun onResume() {
        super.onResume()
        nlog("Activity onResume")
    }

    override fun onPause() {
        super.onPause()
        nlog("Activity onPause")
    }

    override fun onStop() {
        super.onStop()
        nlog("Activity onStop ${powerInfo()}")
    }

    override fun onTrimMemory(level: Int) {
        super.onTrimMemory(level)
        nlog("onTrimMemory level=$level")
    }

    override fun onDestroy() {
        nlog("Activity onDestroy isFinishing=$isFinishing")
        stopSystemWatchers()
        setNetLock(false)
        super.onDestroy()
    }
}