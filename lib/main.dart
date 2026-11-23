import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';
import 'dart:ui' show PlatformDispatcher;
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:flutter_inappwebview/flutter_inappwebview.dart';
import 'package:audio_service/audio_service.dart';
import 'package:audio_session/audio_session.dart';
import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:just_audio/just_audio.dart';
import 'package:permission_handler/permission_handler.dart';
import 'package:youtube_explode_dart/youtube_explode_dart.dart';

enum Mode { off, full, mini }

enum MiniCorner { topLeft, topRight, bottomLeft, bottomRight }

enum RouteState { idle, web, toNative, native, toWeb }

final _idRe = RegExp(r'^[\w-]{11}$');
bool _validId(String? s) => s != null && _idRe.hasMatch(s);

InAppWebViewController? mainCtl, playerCtl;
late final HybridAudioHandler audio;

// ===================== JURNAL DIAGNOSTIC =====================
// Fiecare linie merge în logcat (debugPrint), într-un buffer în memorie și
// într-un fișier persistent (supraviețuiește închiderii aplicației de către
// sistem). Fișierul se citește din aplicație: apăsare lungă pe butonul de
// calitate (ex. "Auto") când playerul e deschis.
final _diagSw = Stopwatch()..start();
File? _diagFile;
final _diagRing = <String>[];
int _diagWrites = 0;
const _diagMaxRing = 3000;
const _diagMaxFileBytes = 1500000;

String _two(int n) => n.toString().padLeft(2, '0');

Future<void> _diagInit() async {
  try {
    final dir = Directory('${Directory.systemTemp.path}/ytdiag');
    if (!dir.existsSync()) dir.createSync(recursive: true);
    final f = File('${dir.path}/ytdiag.log');
    _diagFile = f;
    _diagRotate();
    _diag('APP', '===== pornire aplicație ${DateTime.now().toIso8601String()} =====');
  } catch (e) {
    debugPrint('YTDIAG init eroare: $e');
  }
}

void _diagRotate() {
  final f = _diagFile;
  if (f == null) return;
  try {
    if (f.existsSync() && f.lengthSync() > _diagMaxFileBytes) {
      final old = File('${f.path}.old');
      if (old.existsSync()) old.deleteSync();
      f.renameSync(old.path);
    }
  } catch (_) {}
}

void _diag(String tag, String msg) {
  final ms = _diagSw.elapsedMilliseconds;
  final s = (ms ~/ 1000).toString().padLeft(3, '0');
  final rem = (ms % 1000).toString().padLeft(3, '0');
  final line = 'YTDIAG [+${s}.${rem}s] [$tag] $msg';
  debugPrint(line);

  final t = DateTime.now();
  final full =
      '${_two(t.hour)}:${_two(t.minute)}:${_two(t.second)}.${t.millisecond.toString().padLeft(3, '0')} $line';
  _diagRing.add(full);
  if (_diagRing.length > _diagMaxRing) {
    _diagRing.removeRange(0, _diagRing.length - _diagMaxRing);
  }
  final f = _diagFile;
  if (f != null) {
    try {
      if (++_diagWrites % 500 == 0) _diagRotate();
      f.writeAsStringSync('$full\n', mode: FileMode.append, flush: true);
    } catch (_) {}
  }
}

List<String> _diagReadTail(int n) {
  try {
    final f = _diagFile;
    if (f != null && f.existsSync()) {
      final lines = f.readAsStringSync().split('\n');
      if (lines.isNotEmpty && lines.last.isEmpty) lines.removeLast();
      return lines.length <= n ? lines : lines.sublist(lines.length - n);
    }
  } catch (_) {}
  return _diagRing.length <= n
      ? List<String>.from(_diagRing)
      : _diagRing.sublist(_diagRing.length - n);
}

void _diagClear() {
  _diagRing.clear();
  try {
    final f = _diagFile;
    if (f != null && f.existsSync()) f.writeAsStringSync('');
    if (f != null) {
      final old = File('${f.path}.old');
      if (old.existsSync()) old.deleteSync();
    }
  } catch (_) {}
}

const _proc = {
  ProcessingState.idle: AudioProcessingState.idle,
  ProcessingState.loading: AudioProcessingState.loading,
  ProcessingState.buffering: AudioProcessingState.buffering,
  ProcessingState.ready: AudioProcessingState.ready,
  ProcessingState.completed: AudioProcessingState.completed,
};

class _ResolvedStream {
  final Uri url;
  final String ua;
  final String mimeType;
  final int totalBytes;
  final int tag;
  final bool isLiveHls;
  final String clientName;

  const _ResolvedStream({
    required this.url,
    required this.ua,
    required this.mimeType,
    required this.totalBytes,
    required this.tag,
    required this.clientName,
    this.isLiveHls = false,
  });
}

/// Server HTTP local pe 127.0.0.1 care sparge cererile ExoPlayer în bucăți Range
/// pentru a ocoli limitarea de viteză (throttling) a googlevideo.com.
class ChunkedYtProxy {
  final Future<_ResolvedStream> Function(
      String id, {
      bool forceRefresh,
      int? preferTag,
      String? excludeClient,
      }) resolveStream;

  final _client = HttpClient()
    ..connectionTimeout = const Duration(seconds: 8)
    ..idleTimeout = const Duration(seconds: 12);
  HttpServer? _server;

  static const chunkSize = 256 * 1024;
  static const headPrefetchSize = 256 * 1024;
  static const _maxHeadCache = 3;
  static const vrUa =
      'com.google.android.apps.youtube.vr.oculus/1.56.21 (Linux; U; Android 12; Quest 3)';
  static const iosUa =
      'com.google.ios.youtube/19.29.1 (iPhone16,2; U; CPU iOS 17_5_1 like Mac OS X;)';
  static const androidUa =
      'com.google.android.youtube/19.29.37 (Linux; U; Android 14; en_US; Pixel 8 Pro)';

  static int totalBytes = 0;

  final _headCache = LinkedHashMap<String, Uint8List>();
  final _headInFlight = <String, Future<void>>{};

  static String _newToken() {
    final r = Random.secure();
    return List.generate(4, (_) => r.nextInt(1 << 30).toRadixString(36))
        .join();
  }

  late final String _token = _newToken();

  ChunkedYtProxy(this.resolveStream);

  int get port => _server!.port;

  Future<void> start() async {
    _server ??= await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    _server!.listen(_handleRequest, onError: (e) {
      _diag('PROXY', 'server error: $e');
    });
  }

  Future<void> close() async {
    _headCache.clear();
    _headInFlight.clear();
    try {
      await _server?.close(force: true);
    } catch (_) {}
    _server = null;
    try {
      _client.close(force: true);
    } catch (_) {}
  }

  Uri proxyUriFor(String videoId) =>
      Uri.parse('http://127.0.0.1:$port/audio?id=$videoId&t=$_token');

  void evictHead(String id) {
    _headCache.remove(id);
  }

  /// Pre-încarcă în RAM primii 256 KB ai piesei următoare pentru pornire instantanee.
  Future<void> warmHead(String id) {
    if (_headCache.containsKey(id)) return Future.value();
    return _headInFlight.putIfAbsent(id, () async {
      final sw = Stopwatch()..start();
      try {
        final resolved =
        await resolveStream(id).timeout(const Duration(seconds: 10));
        if (resolved.isLiveHls) return;
        final total = resolved.totalBytes;
        if (total <= 0) return;
        final to = min(headPrefetchSize - 1, total - 1);

        final r = await _client.getUrl(resolved.url);
        r.headers.set(HttpHeaders.rangeHeader, 'bytes=0-$to');
        r.headers.set(HttpHeaders.userAgentHeader, resolved.ua);
        final res = await r.close().timeout(const Duration(seconds: 8));
        if (res.statusCode >= 400) {
          _diag('PROXY', 'warmHead $id HTTP ${res.statusCode}');
          _destroyResponse(res);
          return;
        }

        final b = BytesBuilder(copy: false);
        await for (final d in res.timeout(const Duration(seconds: 8))) {
          b.add(d);
        }
        final bytes = b.takeBytes();
        if (bytes.isNotEmpty) {
          totalBytes += bytes.length;
          _headCache[id] = bytes;
          while (_headCache.length > _maxHeadCache) {
            _headCache.remove(_headCache.keys.first);
          }
          _diag('PROXY',
              'warmHead $id OK (${bytes.length}B în ${sw.elapsedMilliseconds}ms)');
        }
      } catch (e) {
        _diag('PROXY',
            'warmHead $id EROARE după ${sw.elapsedMilliseconds}ms: $e');
      } finally {
        _headInFlight.remove(id);
      }
    });
  }

  static void _destroyResponse(HttpClientResponse r) {
    r.detachSocket().then<void>((s) => s.destroy(), onError: (_) {});
  }

  Future<void> _handleRequest(HttpRequest req) async {
    if (req.uri.queryParameters['t'] != _token) {
      req.response.statusCode = HttpStatus.forbidden;
      await req.response.close();
      return;
    }
    final id = req.uri.queryParameters['id'];
    if (id == null || id.isEmpty) {
      req.response.statusCode = HttpStatus.badRequest;
      await req.response.close();
      return;
    }

    var gone = false;
    req.response.done.then<void>((_) {
      gone = true;
    }, onError: (_) {
      gone = true;
    });

    HttpClientRequest? activeReq;

    void abortInFlight() {
      gone = true;
      try {
        activeReq?.abort();
      } catch (_) {}
      activeReq = null;
    }

    final sw = Stopwatch()..start();
    var cursor = 0;
    var total = 0;

    try {
      var resolved =
      await resolveStream(id).timeout(const Duration(seconds: 10));
      if (gone) return;

      if (resolved.isLiveHls) {
        req.response.statusCode = HttpStatus.found;
        req.response.headers
            .set(HttpHeaders.locationHeader, resolved.url.toString());
        await req.response.close();
        return;
      }

      final lockedTag = resolved.tag;
      total = resolved.totalBytes;

      int start = 0;
      int end = total - 1;
      final rangeHeader = req.headers.value(HttpHeaders.rangeHeader);
      final hasRange = rangeHeader != null && rangeHeader.startsWith('bytes=');

      if (hasRange) {
        final parts = rangeHeader.substring(6).split('-');
        if (parts[0].isNotEmpty) start = int.parse(parts[0]);
        if (parts.length > 1 && parts[1].isNotEmpty) {
          end = min(int.parse(parts[1]), total - 1);
        }
      }

      _diag('PROXY',
          'REQ START id=$id range=${rangeHeader ?? "none"} ($start-$end/$total) tag=$lockedTag client=${resolved.clientName}');

      if (start >= total || start > end) {
        req.response.statusCode = HttpStatus.requestedRangeNotSatisfiable;
        req.response.headers
            .set(HttpHeaders.contentRangeHeader, 'bytes */$total');
        await req.response.close();
        return;
      }

      req.response.statusCode =
      hasRange ? HttpStatus.partialContent : HttpStatus.ok;
      req.response.headers.set(HttpHeaders.contentTypeHeader, resolved.mimeType);
      req.response.headers.set(HttpHeaders.acceptRangesHeader, 'bytes');
      req.response.headers
          .set(HttpHeaders.contentLengthHeader, end - start + 1);
      if (hasRange) {
        req.response.headers
            .set(HttpHeaders.contentRangeHeader, 'bytes $start-$end/$total');
      }

      Future<HttpClientResponse> openChunk(int from) async {
        final to = min(from + chunkSize - 1, end);
        for (var attempt = 0; attempt < 4; attempt++) {
          if (gone) throw const HttpException('upstream: anulat');
          if (attempt > 0) {
            await Future<void>.delayed(Duration(milliseconds: 250 * attempt));
            if (gone) throw const HttpException('upstream: anulat');
          }
          final last = attempt == 3;
          HttpClientRequest? r;
          final cSw = Stopwatch()..start();
          try {
            r = await _client.getUrl(resolved.url);
            if (gone) {
              try {
                r.abort();
              } catch (_) {}
              throw const HttpException('upstream: anulat');
            }
            activeReq = r;
            if (attempt > 0) r.persistentConnection = false;
            r.headers.set(HttpHeaders.rangeHeader, 'bytes=$from-$to');
            r.headers.set(HttpHeaders.userAgentHeader, resolved.ua);
            final res = await r.close().timeout(const Duration(seconds: 10));
            if (identical(activeReq, r)) activeReq = null;

            _diag('PROXY',
                'openChunk id=$id $from-$to att=$attempt (${resolved.clientName}) -> HTTP ${res.statusCode} în ${cSw.elapsedMilliseconds}ms');

            if (gone) {
              _destroyResponse(res);
              throw const HttpException('upstream: anulat');
            }

            final code = res.statusCode;
            if ((code == 403 || code == 410) && !last) {
              _destroyResponse(res);
              _headCache.remove(id);
              if (!gone) {
                resolved = await resolveStream(
                  id,
                  forceRefresh: true,
                  preferTag: lockedTag,
                  excludeClient: resolved.clientName,
                ).timeout(const Duration(seconds: 10));
              }
              continue;
            }
            if (code >= 500 && !last) {
              _destroyResponse(res);
              continue;
            }
            if (code >= 400) {
              _destroyResponse(res);
              throw HttpException('upstream $code');
            }
            return res;
          } on SocketException catch (e) {
            if (identical(activeReq, r)) activeReq = null;
            _diag('PROXY',
                'openChunk SocketException id=$id $from-$to att=$attempt (${cSw.elapsedMilliseconds}ms): $e');
            if (last || gone) rethrow;
          } on TimeoutException catch (e) {
            if (identical(activeReq, r)) activeReq = null;
            _diag('PROXY',
                'openChunk TIMEOUT id=$id $from-$to att=$attempt (${cSw.elapsedMilliseconds}ms): $e');
            if (last || gone) rethrow;
          }
        }
        throw const HttpException('upstream: reîncercare eșuată');
      }

      cursor = start;
      var retries = 0;
      var first = true;

      final cachedHead = start == 0 ? _headCache[id] : null;
      if (cachedHead != null && cachedHead.isNotEmpty) {
        final sliceLen = min(cachedHead.length, end - start + 1);
        final slice = sliceLen == cachedHead.length
            ? cachedHead
            : cachedHead.sublist(0, sliceLen);
        req.response.add(slice);
        await req.response.flush();
        cursor += sliceLen;
        first = false;
        _diag('PROXY',
            'id=$id servit headCache 0-${sliceLen - 1} în ${sw.elapsedMilliseconds}ms');
      }

      while (cursor <= end && !gone) {
        final res = await openChunk(cursor);
        if (gone) {
          _destroyResponse(res);
          break;
        }

        final before = cursor;
        var failed = false;
        final readSw = Stopwatch()..start();
        final it = StreamIterator(res);
        try {
          while (!gone) {
            final hasNext =
            await it.moveNext().timeout(const Duration(seconds: 15));
            if (!hasNext || gone) break;
            final d = it.current;
            if (first) {
              first = false;
              _diag('PROXY',
                  'id=$id PRIMUL OCTET după ${sw.elapsedMilliseconds}ms');
            }
            req.response.add(d);
            await req.response.flush();
            cursor += d.length;
            totalBytes += d.length;
          }
          _diag('PROXY',
              'chunk read OK id=$id $before-${cursor - 1} (${cursor - before}B) în ${readSw.elapsedMilliseconds}ms gone=$gone');
        } catch (e) {
          _diag('PROXY',
              'chunk read EROARE id=$id la cursor=$cursor (citit ${cursor - before}B în ${readSw.elapsedMilliseconds}ms): $e');
          if (gone || (e is! IOException && e is! TimeoutException)) {
            rethrow;
          }
          failed = true;
        } finally {
          await it.cancel().catchError((_) {});
        }

        if (gone) break;
        if (cursor > before) {
          retries = 0;
        } else if (!failed) {
          if (++retries >= 4) {
            throw const HttpException('upstream: răspuns gol');
          }
        } else {
          if (++retries >= 4) {
            throw const HttpException('upstream: prea multe întreruperi');
          }
        }
      }
      await req.response.close();
    } catch (e) {
      if (!gone) _diag('PROXY', 'REQ EROARE id=$id cursor=$cursor: $e');
      try {
        await req.response.close();
      } catch (_) {}
    } finally {
      abortInFlight();
      _diag('PROXY',
          'REQ END id=$id cursor=$cursor/$total gone=$gone totalDur=${sw.elapsedMilliseconds}ms');
    }
  }
}

class HybridAudioHandler extends BaseAudioHandler {
  final player = AudioPlayer(
    handleInterruptions: false,
    androidApplyAudioAttributes: true,
    audioLoadConfiguration: const AudioLoadConfiguration(
      androidLoadControl: AndroidLoadControl(
        minBufferDuration: Duration(seconds: 20),
        maxBufferDuration: Duration(seconds: 40),
        bufferForPlaybackDuration: Duration(milliseconds: 500),
        bufferForPlaybackAfterRebufferDuration: Duration(seconds: 1),
      ),
    ),
  );

  final _yt = YoutubeExplode();

  static const _maxCache = 6;
  static const _cacheTtl = Duration(hours: 4);
  static const _maxRecoverAttempts = 8;
  final _streams = LinkedHashMap<String, Future<_ResolvedStream>>();
  final _streamAt = <String, DateTime>{};
  final _lastForceRefresh = <String, DateTime>{};

  final List<String> _dartPlaylist = [];
  String? _currentPlaylistId;

  late final ChunkedYtProxy proxy;
  late final Future<void> _sessionReady;

  bool native = false;
  bool stopped = false;
  bool transitioning = false;
  bool inOtherApp = false;
  bool inPipMode = false;
  bool hasActiveMedia = false;
  bool screenOff = false;
  bool _wantPlaying = false;
  bool _recovering = false;
  int _recoverAttempts = 0;
  DateTime _lastRecoverAt = DateTime(0);
  DateTime? _stableSince;
  DateTime _nativeStartedAt = DateTime(0);
  DateTime _lastTrackChangeAt = DateTime(0);
  bool _interrupted = false;
  bool _pausedByFocusLoss = false;
  bool _inCall = false;
  bool _pausedByCall = false;
  DateTime _focusPausedAt = DateTime(0);
  bool _focusHeld = false;
  bool _lastNetLock = false;
  bool _mobileData = false;
  StreamSubscription<List<ConnectivityResult>>? _connSub;
  Timer? _diagTimer;
  Timer? _focusProbe;
  VoidCallback? onNativeTrackFinished;

  // watchdog
  Duration _lastGoodPos = Duration.zero;
  Duration _wdLastPos = Duration.zero;
  DateTime _wdLastMove = DateTime.now();
  DateTime? _wdSilentSince;
  int _wdTick = 0;

  ConcatenatingAudioSource? _playlist;
  final _ids = <String>[];
  int _curIdx = 0;
  String? currentId;
  String? queuedId;
  void Function(String id)? onNativeAdvanced;
  Future<void> _q = Future.value();

  bool get isInCall => _inCall;
  bool get isPausedByFocus => _pausedByFocusLoss || _pausedByCall || _inCall;
  bool get isRecentlyFocusPaused =>
      DateTime.now().difference(_focusPausedAt) < const Duration(seconds: 2);

  void markTrackActivity() {
    _lastTrackChangeAt = DateTime.now();
  }

  static const _netlock = MethodChannel('netlock');
  static const _sys = MethodChannel('sys_events');

  /// Citește mereu starea reală din sistem (nu mai rămâne blocat pe "în apel").
  Future<bool> checkInCall() async {
    try {
      final active = await _sys.invokeMethod<bool>('isInCall') ?? false;
      final was = _inCall;
      _inCall = active;
      if (was && !active && _pausedByCall) {
        unawaited(_onCallState(false));
      }
      return active;
    } catch (_) {
      return _inCall;
    }
  }

  Future<bool> _externalActiveNow(bool ours) async {
    try {
      return await _sys.invokeMethod<bool>(
        'isExternalAudioPlaying',
        {'ourPlaying': ours},
      ) ??
          false;
    } catch (_) {
      return false;
    }
  }

  Future<bool> checkExternalAudio() async {
    if (!inOtherApp || screenOff) return false;
    final ourPlaying = native
        ? (player.playing || _wantPlaying)
        : playbackState.value.playing;
    return _externalActiveNow(ourPlaying);
  }

  void _initSysEvents() {
    _sys.setMethodCallHandler((call) async {
      switch (call.method) {
        case 'volumeZero':
          await _onVolumeZero();
          break;
        case 'callState':
          await _onCallState(call.arguments == true);
          break;
        case 'externalMedia':
          await _onExternalMedia();
          break;
        case 'nativeLog':
          _diag('KOTLIN', '${call.arguments}');
          break;
        case 'screenState':
          screenOff = call.arguments != true;
          _diag('SYS', 'screenOn=${call.arguments}');
          break;
      }
    });
    _sys.invokeMethod<bool>('isScreenOn').then((on) {
      screenOff = on == false;
    }, onError: (_) {});
  }

  Future<void> _onExternalMedia() async {
    _diag('SYS',
        'externalMedia -> native=$native inOtherApp=$inOtherApp inPip=$inPipMode screenOff=$screenOff transitioning=$transitioning');
    if (stopped || !inOtherApp || screenOff || transitioning) return;
    if (!native && inPipMode) return;
    if (native &&
        DateTime.now().difference(_nativeStartedAt) <
            const Duration(milliseconds: 350)) {
      return;
    }
    final isPlaying = native
        ? (player.playing || _wantPlaying)
        : playbackState.value.playing;
    if (!isPlaying) return;

    // Confirmare după o scurtă întârziere: ignoră situațiile trecătoare
    // (ex. video-ul mut din WebView încă activ în timpul tranziției).
    await Future<void>.delayed(const Duration(milliseconds: 800));
    if (stopped || !inOtherApp || screenOff || transitioning) return;
    final stillPlaying = native
        ? (player.playing || _wantPlaying)
        : playbackState.value.playing;
    if (!stillPlaying) return;
    if (!await _externalActiveNow(stillPlaying)) {
      _diag('SYS', 'externalMedia infirmat -> ignorat');
      return;
    }
    _pausedByFocusLoss = true;
    _focusPausedAt = DateTime.now();
    _interrupted = false;
    await _pauseInternal();
  }

  Future<void> _onVolumeZero() async {
    _diag('SYS',
        'volumeZero -> pause (native=$native hasActiveMedia=$hasActiveMedia)');
    if (stopped) return;
    if (native) {
      if (player.playing || _wantPlaying) {
        await _pauseInternal();
      }
    } else if (hasActiveMedia) {
      await _pauseInternal();
    }
  }

  Future<void> _onCallState(bool active) async {
    _diag('SYS', 'callState -> $active (native=$native)');
    if (active) {
      _inCall = true;
      if (stopped) return;
      final isPlaying = native
          ? (player.playing || _wantPlaying)
          : playbackState.value.playing;
      if (isPlaying || _pausedByCall) {
        _pausedByCall = true;
        _interrupted = false;
        await _pauseInternal();
      }
    } else {
      _inCall = false;
      final shouldResume = _pausedByCall;
      _pausedByCall = false;
      if (shouldResume && !stopped) {
        await play();
      }
    }
  }

  Future<void> _pauseInternal({bool releaseFocus = true}) async {
    if (native) {
      _wantPlaying = false;
      await player.pause();
      if (releaseFocus) await _releaseFocus();
    } else {
      await _js('mediaCmd("pause")');
      final st = playbackState.value;
      if (st.playing) publish(false, st.position);
      if (releaseFocus) unawaited(_releaseFocus());
    }
  }

  void syncWebFocus(bool webPlaying) {
    if (native) return;
    if (_focusHeld) {
      unawaited(_releaseFocus());
    }
  }

  Future<void> _setNetLock(bool on) async {
    _diag('NETLOCK', 'cerere setNetLock($on)');
    try {
      await _netlock.invokeMethod('set', on);
      _diag('NETLOCK', 'setNetLock($on) OK');
    } catch (e) {
      _diag('NETLOCK', 'setNetLock($on) EȘUAT: $e');
    }
  }

  void updateNetLock() {
    final s = player.playerState;
    final need = native &&
        !stopped &&
        (transitioning ||
            _recovering ||
            _wantPlaying ||
            (s.playing &&
                s.processingState != ProcessingState.completed &&
                s.processingState != ProcessingState.idle));
    if (need != _lastNetLock) {
      _lastNetLock = need;
      unawaited(_setNetLock(need));
    }
  }

  Future<void> _initNet() async {
    try {
      _setNet(await Connectivity().checkConnectivity());
      _connSub = Connectivity().onConnectivityChanged.listen(_setNet);
    } catch (_) {}
  }

  void _setNet(List<ConnectivityResult> r) {
    _mobileData = r.contains(ConnectivityResult.mobile) &&
        !r.contains(ConnectivityResult.wifi) &&
        !r.contains(ConnectivityResult.ethernet);
    _diag('NET', 'connectivity=$r mobileData=$_mobileData');
  }

  HybridAudioHandler() {
    proxy = ChunkedYtProxy(resolveStream);
    _initSysEvents();
    _sessionReady = _initSession();
    unawaited(_initNet());

    _diagTimer = Timer.periodic(const Duration(seconds: 1), (_) {
      if (!native) {
        _wdLastMove = DateTime.now();
        _wdSilentSince = null;
        return;
      }
      final now = DateTime.now();
      final pos = player.position;
      final buf = player.bufferedPosition;

      if (player.playing &&
          player.processingState == ProcessingState.ready &&
          pos > Duration.zero) {
        _lastGoodPos = pos;
      }
      if ((pos - _wdLastPos).abs() > const Duration(milliseconds: 200)) {
        _wdLastPos = pos;
        _wdLastMove = now;
      }

      if (++_wdTick % 5 == 0) {
        _diag('HEARTBEAT',
            'id=$currentId pos=${pos.inMilliseconds}ms buf=${buf.inMilliseconds}ms ahead=${(buf - pos).inMilliseconds}ms playing=${player.playing} state=${player.processingState.name} netLock=$_lastNetLock want=$_wantPlaying focusLoss=$_pausedByFocusLoss intr=$_interrupted call=$_inCall callPaused=$_pausedByCall screenOff=$screenOff other=$inOtherApp stopped=$stopped recov=$_recovering');
      }

      final eligible = _wantPlaying &&
          !stopped &&
          !transitioning &&
          !_recovering &&
          !isPausedByFocus &&
          currentId != null &&
          player.processingState != ProcessingState.completed;
      if (!eligible) {
        _wdLastMove = now;
        _wdSilentSince = null;
        return;
      }

      // Pauză "silențioasă": vrem redare, playerul e ready dar nu cântă.
      if (!player.playing && player.processingState == ProcessingState.ready) {
        _wdSilentSince ??= now;
        if (now.difference(_wdSilentSince!) > const Duration(seconds: 3)) {
          _wdSilentSince = null;
          _diag('EXO', 'pauză silențioasă detectată -> reluare');
          unawaited(_resumeSilent());
        }
        _wdLastMove = now;
        return;
      }
      _wdSilentSince = null;

      // Blocaj: poziția nu avansează.
      if (now.difference(_wdLastMove) > const Duration(seconds: 12)) {
        _diag('EXO', 'blocaj detectat la ${pos.inMilliseconds}ms -> recover');
        _wdLastMove = now;
        unawaited(_recoverNativePlayback());
      }
    });

    player.playingStream.listen((isPlaying) {
      if (!native) return;
      final pos = player.position.inMilliseconds;
      final buf = player.bufferedPosition.inMilliseconds;
      _diag('EXO',
          'playing -> $isPlaying state=${player.processingState.name} pos=${pos}ms buf=${buf}ms ahead=${buf - pos}ms want=$_wantPlaying focusLoss=$_pausedByFocusLoss');
    });

    player.playerStateStream.listen((s) {
      updateNetLock();
      if (native &&
          !stopped &&
          !transitioning &&
          !_recovering &&
          !isPausedByFocus &&
          _wantPlaying &&
          currentId != null &&
          s.processingState == ProcessingState.idle) {
        _diag('EXO', 'watchdog idle detectat pentru $currentId -> recover');
        unawaited(_recoverNativePlayback());
      }
    });
    player.currentIndexStream.listen(_onIndex);

    player.playbackEventStream.listen((_) {
      if (native) {
        if (player.playing &&
            player.processingState == ProcessingState.ready) {
          _stableSince ??= DateTime.now();
          if (DateTime.now().difference(_stableSince!) >
              const Duration(seconds: 15)) {
            _recoverAttempts = 0;
          }
        } else {
          _stableSince = null;
        }
        publish(
          player.playing,
          player.position,
          _proc[player.processingState]!,
          player.bufferedPosition,
        );
      }
    }, onError: (Object e, StackTrace st) {
      final det = e is PlayerException ? 'code=${e.code} msg=${e.message}' : '$e';
      _diag('EXO', 'playbackEventStream EROARE: $det');
      if (native && !stopped && _wantPlaying && currentId != null) {
        unawaited(_recoverNativePlayback());
      }
    });

    player.processingStateStream.listen((s) {
      final pos = player.position.inMilliseconds;
      final buf = player.bufferedPosition.inMilliseconds;
      _diag('EXO',
          'state -> ${s.name} playing=${player.playing} pos=${pos}ms buf=${buf}ms ahead=${buf - pos}ms');
      updateNetLock();
      if (native && !stopped && s == ProcessingState.completed) {
        onNativeTrackFinished?.call();
      }
    });

    player.durationStream.listen((d) {
      final cur = mediaItem.value;
      if (native && cur != null && d != null) {
        mediaItem.add(cur.copyWith(duration: d));
      }
    });
  }

  Future<void> _resumeSilent() async {
    if (!native || stopped || !_wantPlaying || isPausedByFocus) return;
    if (!await _acquireFocusRetry()) return;
    if (!native || stopped || !_wantPlaying || isPausedByFocus) return;
    try {
      await player.play();
    } catch (e) {
      _diag('EXO', 'resumeSilent EȘUAT: $e');
    }
  }

  AudioSource _buildAudioSource(String id, _ResolvedStream resolved) {
    if (resolved.isLiveHls) {
      return AudioSource.uri(
        resolved.url,
        headers: {'User-Agent': resolved.ua},
        tag: id,
      );
    }
    return AudioSource.uri(proxy.proxyUriFor(id), tag: id);
  }

  Future<void> _recoverNativePlayback() async {
    if (_recovering || !native || stopped || !_wantPlaying || isPausedByFocus) {
      return;
    }
    final id = currentId;
    if (id == null) return;

    final now = DateTime.now();
    if (now.difference(_lastRecoverAt) > const Duration(seconds: 60)) {
      _recoverAttempts = 0;
    }
    if (_recoverAttempts >= _maxRecoverAttempts) {
      _diag('RECOVER', 'limită atinsă pentru $id (se reia la play manual)');
      return;
    }

    _recovering = true;
    _lastRecoverAt = now;
    _lastTrackChangeAt = now;
    _recoverAttempts++;
    _stableSince = null;
    updateNetLock();
    final cur = player.position;
    final resumePos = cur > _lastGoodPos ? cur : _lastGoodPos;
    _diag('RECOVER',
        'start id=$id attempt=$_recoverAttempts pos=${cur.inMilliseconds}ms good=${_lastGoodPos.inMilliseconds}ms');
    var ok = false;
    try {
      final backoff = min(300 * _recoverAttempts, 3000);
      await Future<void>.delayed(Duration(milliseconds: backoff));
      if (!native || stopped || !_wantPlaying || currentId != id) return;
      final resolved = await resolveStream(id, forceRefresh: true);
      if (!native || stopped || !_wantPlaying || currentId != id) return;
      _ids
        ..clear()
        ..add(id);
      _curIdx = 0;
      queuedId = null;
      _playlist = ConcatenatingAudioSource(
        useLazyPreparation: false,
        children: [_buildAudioSource(id, resolved)],
      );
      await player.setAudioSource(
        _playlist!,
        initialPosition: resolved.isLiveHls ? null : resumePos,
      );
      if (_wantPlaying && !isPausedByFocus) {
        await _acquireFocusRetry();
        await player.play();
      }
      ok = true;
      _wdLastMove = DateTime.now();
      _wdLastPos = resumePos;
      _diag('RECOVER', 'OK id=$id pos=${resumePos.inMilliseconds}ms');
    } catch (e) {
      _diag('RECOVER', 'EȘUAT id=$id: $e');
    } finally {
      _recovering = false;
      updateNetLock();
    }

    if (!ok) {
      Future<void>.delayed(const Duration(seconds: 2), () {
        if (native &&
            !stopped &&
            _wantPlaying &&
            !isPausedByFocus &&
            currentId == id) {
          unawaited(_recoverNativePlayback());
        }
      });
    }
  }

  void clearPlaylistContext() {
    _currentPlaylistId = null;
    _dartPlaylist.clear();
  }

  Future<void> loadPlaylistContext(String? listId) async {
    if (listId == null || listId.isEmpty) {
      clearPlaylistContext();
      return;
    }
    if (_currentPlaylistId == listId && _dartPlaylist.isNotEmpty) return;
    _currentPlaylistId = listId;
    _dartPlaylist.clear();
    try {
      final videos = await _yt.playlists
          .getVideos(listId)
          .take(50)
          .toList()
          .timeout(const Duration(seconds: 10));
      if (_currentPlaylistId != listId) return;
      _dartPlaylist.addAll(videos.map((v) => v.id.value));
      _diag('PLAYLIST',
          'încărcate ${_dartPlaylist.length} clipuri pentru $listId');
    } catch (e) {
      _diag('PLAYLIST', 'eroare încărcare $listId: $e');
    }
  }

  String? nextInDartPlaylist(String currentVid) {
    final idx = _dartPlaylist.indexOf(currentVid);
    if (idx >= 0 && idx + 1 < _dartPlaylist.length) {
      return _dartPlaylist[idx + 1];
    }
    return null;
  }

  Future<String?> fetchRelatedNextId(String id) async {
    final plNext = nextInDartPlaylist(id);
    if (_validId(plNext) && plNext != id) {
      _diag('PLAYLIST', 'next din playlist pentru $id -> $plNext');
      return plNext;
    }

    final sw = Stopwatch()..start();
    try {
      final v = await _yt.videos.get(id).timeout(const Duration(seconds: 8));
      final rel = await _yt.videos
          .getRelatedVideos(v)
          .timeout(const Duration(seconds: 8));
      if (rel == null) return null;
      for (final item in rel) {
        final cand = item.id.value;
        if (_validId(cand) && cand != id) {
          _diag('RELATED',
              'for=$id -> $cand în ${sw.elapsedMilliseconds}ms');
          return cand;
        }
      }
    } catch (e) {
      _diag('RELATED',
          'eroare pentru $id după ${sw.elapsedMilliseconds}ms: $e');
    }
    return null;
  }

  void _onIndex(int? i) {
    if (!native || i == null || i == _curIdx || i >= _ids.length) return;
    _curIdx = i;
    _lastTrackChangeAt = DateTime.now();
    currentId = _ids[i];
    _recoverAttempts = 0;
    _stableSince = null;
    _lastGoodPos = Duration.zero;
    _wdLastPos = Duration.zero;
    _wdLastMove = DateTime.now();
    if (queuedId == currentId) queuedId = null;
    _diag('EXO', 'currentIndex -> $i (currentId=$currentId)');
    onNativeAdvanced?.call(currentId!);
  }

  Future<void> _serial(Future<void> Function() f) => _q = _q
      .then((_) => f())
      .catchError((Object e) => _diag('QUEUE', 'eroare: $e'));

  Future<void> queueNext(String id) {
    if (!native || id == currentId || id == queuedId) return Future.value();
    return _serial(() async {
      final pl = _playlist;
      if (!native || pl == null || id == currentId || id == queuedId) return;
      _diag('QUEUE', 'queueNext start id=$id');
      final resolved = await resolveStream(id);
      if (!resolved.isLiveHls) {
        unawaited(proxy.warmHead(id));
      }
      if (!native || !identical(pl, _playlist)) return;
      if (queuedId != null && _ids.length - 1 > _curIdx) {
        await pl.removeAt(_ids.length - 1);
        _ids.removeLast();
      }
      _ids.add(id);
      queuedId = id;
      try {
        await pl.add(_buildAudioSource(id, resolved));
      } catch (e) {
        if (identical(pl, _playlist) && _ids.isNotEmpty && _ids.last == id) {
          _ids.removeLast();
        }
        if (queuedId == id) queuedId = null;
        rethrow;
      }
      _diag('QUEUE', 'queueNext adăugat id=$id în playlist');
    });
  }

  Future<bool> advanceToQueued({String? only}) async {
    if (!native || queuedId == null || !player.hasNext) return false;
    if (only != null && only != queuedId) return false;
    _diag('QUEUE', 'advanceToQueued -> $queuedId');
    await player.seekToNext();
    return true;
  }

  Future<void> _js(String s) async => playerCtl?.evaluateJavascript(source: s);

  /// După pierderea focusului: dacă nu cântă nimic extern, reia singur.
  /// Necesar pentru pierderile permanente, care nu trimit niciodată "end".
  void _scheduleFocusProbe(int n) {
    _focusProbe?.cancel();
    _focusProbe = Timer(Duration(milliseconds: n == 0 ? 1500 : 3000), () async {
      if (!native || stopped || !_interrupted || !_pausedByFocusLoss) return;
      if (await checkInCall()) return;
      if (await _externalActiveNow(false)) {
        _diag('FOCUS', 'probe n=$n: audio extern activ, mai aștept');
        if (n < 40) _scheduleFocusProbe(n + 1);
        return;
      }
      _diag('FOCUS', 'probe: niciun audio extern -> reluare');
      _interrupted = false;
      _pausedByFocusLoss = false;
      await play();
    });
  }

  Future<void> _initSession() async {
    final session = await AudioSession.instance;
    await session.configure(const AudioSessionConfiguration(
      androidAudioAttributes: AndroidAudioAttributes(
        contentType: AndroidAudioContentType.music,
        usage: AndroidAudioUsage.media,
      ),
      androidAudioFocusGainType: AndroidAudioFocusGainType.gain,
      androidWillPauseWhenDucked: false,
    ));

    session.interruptionEventStream.listen((e) async {
      _diag('FOCUS',
          'interruption begin=${e.begin} type=${e.type} native=$native inOtherApp=$inOtherApp screenOff=$screenOff playing=${player.playing}');

      if (!native) return;

      if (e.begin) {
        if (await checkInCall()) {
          _pausedByCall = true;
          _interrupted = false;
          await _pauseInternal();
          return;
        }

        if (e.type == AudioInterruptionType.duck) {
          if (inOtherApp && !screenOff) {
            _pausedByFocusLoss = true;
            _focusPausedAt = DateTime.now();
            _interrupted = false;
            await _pauseInternal(releaseFocus: true);
          }
          return;
        }

        _pausedByFocusLoss = true;
        _focusPausedAt = DateTime.now();
        final wasPlaying = player.playing || _wantPlaying;
        final foreground = inOtherApp && !screenOff;

        // Utilizator într-o altă aplicație cu ecranul aprins: nu reluăm.
        // Altfel (ecran stins / în aplicație): reluăm, inclusiv la pierdere permanentă.
        _interrupted = !foreground && wasPlaying;

        await _pauseInternal(releaseFocus: !_interrupted);
        if (_interrupted) _scheduleFocusProbe(0);
      } else {
        if (await checkInCall()) return;
        final shouldResume = _interrupted;
        _interrupted = false;
        _pausedByFocusLoss = false;
        _focusProbe?.cancel();
        if (shouldResume && !stopped) await play();
      }
    });

    session.becomingNoisyEventStream.listen((_) {
      _diag('FOCUS', 'becomingNoisy native=$native');
      pause();
    });
  }

  Future<bool> _acquireFocus({bool forceRefresh = false}) async {
    await _sessionReady;
    final s = await AudioSession.instance;
    if (forceRefresh && _focusHeld) {
      try {
        await s.setActive(false);
      } catch (_) {}
      _focusHeld = false;
    }
    final ok = await s.setActive(true);
    _focusHeld = ok;
    _diag('FOCUS', 'setActive(true) force=$forceRefresh -> $ok');
    return ok;
  }

  Future<bool> _acquireFocusRetry() async {
    for (var i = 0; i < 3; i++) {
      try {
        if (await _acquireFocus(forceRefresh: true)) return true;
      } catch (e) {
        _diag('FOCUS', 'acquire EROARE: $e');
      }
      await Future<void>.delayed(const Duration(milliseconds: 300));
    }
    return false;
  }

  Future<void> _releaseFocus() async {
    await _sessionReady;
    if (!_focusHeld) return;
    _focusHeld = false;
    final s = await AudioSession.instance;
    await s.setActive(false);
    _diag('FOCUS', 'setActive(false)');
  }

  void clearFocusBlock() {
    _pausedByFocusLoss = false;
    _interrupted = false;
    _pausedByCall = false;
    _focusProbe?.cancel();
  }

  Future<_ResolvedStream> _fetchStream(
      String id, {
        int? preferTag,
        String? excludeClient,
      }) async {
    final sw = Stopwatch()..start();
    final allClients = [
      (
      name: 'androidVr',
      client: YoutubeApiClient.androidVr,
      ua: ChunkedYtProxy.vrUa,
      ),
      (
      name: 'ios',
      client: YoutubeApiClient.ios,
      ua: ChunkedYtProxy.iosUa,
      ),
      (
      name: 'android',
      client: YoutubeApiClient.android,
      ua: ChunkedYtProxy.androidUa,
      ),
    ];

    final candidates = excludeClient == null
        ? allClients
        : [
      ...allClients.where((c) => c.name != excludeClient),
      ...allClients.where((c) => c.name == excludeClient),
    ];

    Object? lastErr;
    for (final entry in candidates) {
      try {
        final m = await _yt.videos.streams
            .getManifest(id, ytClients: [entry.client])
            .timeout(const Duration(seconds: 10));

        if (m.audioOnly.isNotEmpty) {
          final info = _pickAudio(m, preferTag: preferTag);
          _diag('STREAM',
              'id=$id client=${entry.name} tag=${info.tag} ${info.bitrate.kiloBitsPerSecond.toStringAsFixed(0)}kbps size=${info.size.totalBytes}B în ${sw.elapsedMilliseconds}ms');
          return _ResolvedStream(
            url: info.url,
            ua: entry.ua,
            mimeType: info.codec.mimeType,
            totalBytes: info.size.totalBytes,
            tag: info.tag,
            clientName: entry.name,
            isLiveHls: false,
          );
        }
      } catch (e) {
        lastErr = e;
        _diag('STREAM', 'id=$id client=${entry.name} eșuat: $e');
      }
    }

    try {
      final hls = await _yt.videos.streams
          .getHttpLiveStreamUrl(VideoId(id))
          .timeout(const Duration(seconds: 8));
      if (hls.isNotEmpty) {
        _diag('STREAM', 'id=$id LIVE HLS în ${sw.elapsedMilliseconds}ms');
        return _ResolvedStream(
          url: Uri.parse(hls),
          ua: ChunkedYtProxy.iosUa,
          mimeType: 'application/x-mpegURL',
          totalBytes: 0,
          tag: 0,
          clientName: 'hls',
          isLiveHls: true,
        );
      }
    } catch (e) {
      lastErr ??= e;
    }

    throw lastErr ?? StateError('fără stream disponibil pentru $id');
  }

  AudioOnlyStreamInfo _pickAudio(StreamManifest m, {int? preferTag}) {
    final all = m.audioOnly;
    if (preferTag != null) {
      for (final s in all) {
        if (s.tag == preferTag) return s;
      }
    }
    if (_mobileData) {
      final ok = all.where((s) => s.bitrate.kiloBitsPerSecond >= 45);
      if (ok.isNotEmpty) {
        return ok.reduce((a, b) =>
        a.bitrate.bitsPerSecond <= b.bitrate.bitsPerSecond ? a : b);
      }
    }
    final aac = all.where((s) => s.container == StreamContainer.mp4);
    return (aac.isNotEmpty ? aac : all).withHighestBitrate();
  }

  Future<_ResolvedStream> resolveStream(
      String id, {
        bool forceRefresh = false,
        int? preferTag,
        String? excludeClient,
      }) {
    final now = DateTime.now();
    if (forceRefresh) {
      final last = _lastForceRefresh[id];
      if (last != null && now.difference(last) < const Duration(seconds: 3)) {
        forceRefresh = false;
      } else {
        _lastForceRefresh[id] = now;
      }
    }

    final old = _streamAt[id];
    if (forceRefresh || (old != null && now.difference(old) > _cacheTtl)) {
      _streams.remove(id);
      _streamAt.remove(id);
      proxy.evictHead(id);
    }

    final f = _streams.putIfAbsent(id, () {
      _streamAt[id] = DateTime.now();
      return _fetchStream(
        id,
        preferTag: preferTag,
        excludeClient: excludeClient,
      );
    });

    while (_streams.length > _maxCache) {
      final k = _streams.keys.firstWhere(
              (k) => k != id && k != currentId && k != queuedId,
          orElse: () => id);
      if (k == id) break;
      _streams.remove(k);
      _streamAt.remove(k);
      _lastForceRefresh.remove(k);
      proxy.evictHead(k);
    }

    return f.catchError((Object e) {
      if (identical(_streams[id], f)) {
        _streams.remove(id);
        _streamAt.remove(id);
        proxy.evictHead(id);
      }
      throw e;
    });
  }

  Future<void> prefetch(String id, {bool warmAudioHead = true}) async {
    try {
      final resolved = await resolveStream(id);
      if (warmAudioHead && !resolved.isLiveHls) {
        await proxy.warmHead(id);
      }
    } catch (_) {}
  }

  Future<void> prepareAndStartNative(
      String id,
      Duration pos, {
        required bool play,
      }) async {
    final sw = Stopwatch()..start();
    _nativeStartedAt = DateTime.now();
    _lastTrackChangeAt = _nativeStartedAt;
    _diag('NATIVE',
        'prepareAndStartNative id=$id pos=${pos.inMilliseconds}ms play=$play');
    final resolved = await resolveStream(id);
    _ids
      ..clear()
      ..add(id);
    _curIdx = 0;
    currentId = id;
    queuedId = null;
    _recoverAttempts = 0;
    _stableSince = null;
    _lastGoodPos = pos;
    _wdLastPos = pos;
    _wdLastMove = DateTime.now();
    final inCallNow = await checkInCall();
    _wantPlaying = play && !isPausedByFocus && !inCallNow;
    _playlist = ConcatenatingAudioSource(
      useLazyPreparation: false,
      children: [_buildAudioSource(id, resolved)],
    );
    await player.setAudioSource(
      _playlist!,
      initialPosition: resolved.isLiveHls ? null : pos,
    );

    if (_wantPlaying) {
      final ok = await _acquireFocusRetry();
      if (!ok) {
        _pausedByFocusLoss = true;
        _wantPlaying = false;
        native = true;
        updateNetLock();
        return;
      }
      native = true;
      updateNetLock();
      unawaited(player.play());
      if (inOtherApp && !screenOff && await checkExternalAudio()) {
        _diag('SYS', 'externalAudio detectat la pornirea native -> pause');
        _pausedByFocusLoss = true;
        _focusPausedAt = DateTime.now();
        _interrupted = false;
        await _pauseInternal();
        return;
      }
      await player.positionStream
          .firstWhere(
            (p) =>
        player.playing &&
            player.processingState == ProcessingState.ready &&
            (resolved.isLiveHls ||
                p > pos + const Duration(milliseconds: 30)),
      )
          .timeout(const Duration(seconds: 8),
          onTimeout: () => player.position);
      _diag('NATIVE',
          'prepareAndStartNative READY în ${sw.elapsedMilliseconds}ms pos=${player.position.inMilliseconds}ms');
    } else {
      native = true;
      updateNetLock();
    }
  }

  Future<({Duration pos, bool playing})> endNative() async {
    _diag('NATIVE',
        'endNative pos=${player.position.inMilliseconds}ms playing=${player.playing}');
    transitioning = false;
    _wantPlaying = false;
    _stableSince = null;
    _lastTrackChangeAt = DateTime.now();
    _focusProbe?.cancel();
    final cur = player.position;
    final r = (
    pos: cur > _lastGoodPos ? cur : _lastGoodPos,
    playing: player.playing,
    );
    native = false;
    _playlist = null;
    _ids.clear();
    _curIdx = 0;
    currentId = null;
    queuedId = null;
    updateNetLock();
    await player.stop();
    await _releaseFocus();
    return r;
  }

  void publish(
      bool playing,
      Duration pos, [
        AudioProcessingState ps = AudioProcessingState.ready,
        Duration? buffered,
      ]) {
    playbackState.add(PlaybackState(
      controls: [
        MediaControl.skipToPrevious,
        MediaControl.rewind,
        playing ? MediaControl.pause : MediaControl.play,
        MediaControl.fastForward,
        MediaControl.skipToNext,
      ],
      systemActions: const {MediaAction.seek},
      androidCompactActionIndices: const [0, 2, 4],
      processingState: ps,
      playing: playing,
      updatePosition: pos,
      bufferedPosition: buffered ?? pos,
      speed: 1.0,
    ));
  }

  @override
  Future<void> play() async {
    _diag('CMD', 'play() native=$native state=${player.processingState.name}');
    if (await checkInCall()) {
      _diag('CMD', 'play() blocat: apel activ');
      return;
    }
    stopped = false;
    clearFocusBlock();
    _lastTrackChangeAt = DateTime.now();
    if (native) {
      _wantPlaying = true;
      _recoverAttempts = 0;
      _wdLastMove = DateTime.now();
      final ok = await _acquireFocusRetry();
      if (!ok) {
        _pausedByFocusLoss = true;
        _wantPlaying = false;
        return;
      }
      if (player.processingState == ProcessingState.idle &&
          currentId != null) {
        await _recoverNativePlayback();
        return;
      }
      await player.play();
    } else {
      await _releaseFocus();
      await _js('mediaCmd("play")');
    }
  }

  @override
  Future<void> pause() async {
    _diag('CMD',
        'pause() native=$native pos=${player.position.inMilliseconds}ms');
    clearFocusBlock();
    await _pauseInternal();
  }

  @override
  Future<void> seek(Duration position) async {
    if (native) {
      _lastGoodPos = position;
      _wdLastPos = position;
      _wdLastMove = DateTime.now();
      await player.seek(position);
    } else {
      await _js('mediaCmd("seek", ${position.inMilliseconds / 1000})');
    }
  }

  @override
  Future<void> fastForward() => native
      ? seek(player.position + const Duration(seconds: 10))
      : _js('mediaCmd("rel", 10)');

  @override
  Future<void> rewind() => native
      ? seek(Duration(
      milliseconds: max(0, player.position.inMilliseconds - 10000)))
      : _js('mediaCmd("rel", -10)');

  @override
  Future<void> skipToNext() async {
    _diag('CMD', 'skipToNext() native=$native queuedId=$queuedId');
    _lastTrackChangeAt = DateTime.now();
    if (await advanceToQueued()) return;
    if (native && onNativeTrackFinished != null) {
      onNativeTrackFinished!.call();
      return;
    }
    await _js('mediaCmd("next")');
  }

  @override
  Future<void> skipToPrevious() async {
    _lastTrackChangeAt = DateTime.now();
    if (native && player.position > const Duration(seconds: 4)) {
      await seek(Duration.zero);
      return;
    }
    await _js('mediaCmd("prev")');
  }

  @override
  Future<void> stop() async {
    _diag('CMD', 'stop()');
    stopped = true;
    transitioning = false;
    _wantPlaying = false;
    _stableSince = null;
    native = false;
    _playlist = null;
    _ids.clear();
    _curIdx = 0;
    currentId = null;
    queuedId = null;
    _lastGoodPos = Duration.zero;
    clearPlaylistContext();
    clearFocusBlock();
    updateNetLock();
    await player.stop();
    await _js('hardPause()');
    await _releaseFocus();
    mediaItem.add(null);
    playbackState
        .add(PlaybackState(processingState: AudioProcessingState.idle));
  }

  Future<void> disposeHandler() async {
    _diagTimer?.cancel();
    _focusProbe?.cancel();
    await _connSub?.cancel();
    await proxy.close();
    try {
      _yt.close();
    } catch (_) {}
    await player.dispose();
  }
}

Future<void> _initPermissions() async {
  try {
    final n = await Permission.notification.request();
    _diag('PERM', 'notification=$n');
    var b = await Permission.ignoreBatteryOptimizations.status;
    _diag('PERM', 'ignoreBatteryOptimizations=$b');
    if (!b.isGranted) {
      b = await Permission.ignoreBatteryOptimizations.request();
      _diag('PERM', 'ignoreBatteryOptimizations după cerere=$b');
    }
  } catch (e) {
    _diag('PERM', 'EROARE: $e');
  }
}

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await _diagInit();
  FlutterError.onError = (d) {
    _diag('ERR', 'Flutter: ${d.exceptionAsString()}');
    FlutterError.presentError(d);
  };
  PlatformDispatcher.instance.onError = (e, st) {
    _diag('ERR', 'Async: $e\n$st');
    return true;
  };
  await SystemChrome.setPreferredOrientations([
    DeviceOrientation.portraitUp,
  ]);
  unawaited(_initPermissions());
  audio = await AudioService.init(
    builder: () => HybridAudioHandler(),
    config: const AudioServiceConfig(
      androidNotificationChannelId: 'ytmini.playback',
      androidNotificationChannelName: 'Redare YouTube',
      androidStopForegroundOnPause: false,
    ),
  );
  await audio.proxy.start();
  runApp(MaterialApp(
    debugShowCheckedModeBanner: false,
    themeMode: ThemeMode.system,
    theme: ThemeData(
      brightness: Brightness.light,
      scaffoldBackgroundColor: Colors.white,
    ),
    darkTheme: ThemeData(
      brightness: Brightness.dark,
      scaffoldBackgroundColor: const Color(0xFF0F0F0F),
    ),
    home: const Home(),
  ));
}

const _allowedDomains = [
  'youtube.com',
  'google.com',
  'googlevideo.com',
  'ytimg.com',
  'gstatic.com',
  'googleusercontent.com',
];

bool _hostIn(String host, String domain) =>
    host == domain || host.endsWith('.$domain');

Future<NavigationActionPolicy> blockApp(
    InAppWebViewController c, NavigationAction a) async {
  final u = a.request.url;
  if (u == null) return NavigationActionPolicy.CANCEL;

  final host = u.host.toLowerCase();

  final isAllowed = (u.scheme == 'http' || u.scheme == 'https') &&
      !_hostIn(host, 'play.google.com') &&
      _allowedDomains.any((d) => _hostIn(host, d));

  return isAllowed
      ? NavigationActionPolicy.ALLOW
      : NavigationActionPolicy.CANCEL;
}

List<ContentBlocker> _blockers() => [
  for (final p in [
    r'.*doubleclick\.net.*',
    r'.*googlesyndication\.com.*',
    r'.*googleadservices\.com.*',
    r'.*youtube\.com/pagead/.*',
    r'.*youtube\.com/youtubei/v1/log_event.*',
    r'.*youtube\.com/api/stats/(qoe|ads).*',
    r'.*youtube\.com/ptracking.*',
    r'.*youtube\.com/csi_204.*',
  ])
    ContentBlocker(
      trigger: ContentBlockerTrigger(urlFilter: p),
      action: ContentBlockerAction(type: ContentBlockerActionType.BLOCK),
    ),
];

const cleanJs = r'''
(() => {
  const OPEN_APP_RE = /deschide aplica|open app|open in app/i;
  const SEL = 'ytm-open-app-button, ytm-mealbar-promo-renderer, [class*="open-app"]';
  const cleanNode = root => {
    if (!root || root.nodeType !== 1) return;
    if (root.matches && root.matches(SEL)) { root.remove(); return; }
    root.querySelectorAll && root.querySelectorAll(SEL).forEach(e => e.remove());
    const btns = root.matches && root.matches('a, button')
      ? [root]
      : (root.querySelectorAll ? root.querySelectorAll('a, button') : []);
    btns.forEach(e => {
      const t = (e.textContent || '').trim();
      if (t.length > 0 && t.length < 40 && OPEN_APP_RE.test(t)) e.remove();
    });
  };
  let pendingNodes = [];
  let scheduled = false;
  const flush = () => {
    scheduled = false;
    if (window.__bg) { pendingNodes.length = 0; return; }
    const batch = pendingNodes.splice(0);
    for (const n of batch) cleanNode(n);
  };
  const obs = new MutationObserver(muts => {
    if (window.__bg) return;
    for (const m of muts) {
      for (const n of m.addedNodes) {
        if (n.nodeType === 1) pendingNodes.push(n);
      }
    }
    if (pendingNodes.length && !scheduled) {
      scheduled = true;
      setTimeout(flush, 250);
    }
  });
  const start = () => {
    cleanNode(document.body);
    obs.observe(document.documentElement, {childList: true, subtree: true});
  };
  if (document.body) start();
  else document.addEventListener('DOMContentLoaded', start, {once: true});
})();
''';

const mainJs = r'''
const oa = document.createElement('style');
oa.textContent = `
  ytm-open-app-button, ytm-mealbar-promo-renderer, [class*="open-app"] {
    display: none !important;
  }
  #ytmini-mic-btn {
    width: 36px;
    height: 36px;
    min-width: 36px;
    border-radius: 50%;
    border: none;
    background: rgba(128, 128, 128, 0.2);
    color: inherit;
    margin: 0 8px 0 4px;
    padding: 0;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
`;
document.documentElement.appendChild(oa);

const getSearchInput = () => document.querySelector(
  'ytm-mobile-topbar-renderer[mode="searching"] input, ' +
  'header.mobile-topbar-header[data-mode="searching"] input, ' +
  '.ytSearchboxComponentInput, ' +
  'input.searchbox-input, ' +
  'input[name="search_query"]'
);

const isSearching = () => {
  if (document.querySelector(
    'ytm-mobile-topbar-renderer[mode="searching"], header.mobile-topbar-header[data-mode="searching"]'
  )) {
    return true;
  }

  const sugg = document.querySelector(
    '.ytSearchboxComponentSuggestionsContainer, ytm-search-suggestions-section-renderer, .gstl_50, .gssb_c, .sbdd_b, [role="listbox"]'
  );
  if (sugg && sugg.offsetParent !== null && sugg.getBoundingClientRect().height > 0) {
    return true;
  }

  const inp = getSearchInput();
  return !!(inp && inp === document.activeElement && inp.offsetParent !== null);
};

window.__applyVoiceQuery = text => {
  const inp = getSearchInput();
  if (!inp || !text) return;
  inp.focus();
  const setter = Object.getOwnPropertyDescriptor(
    window.HTMLInputElement.prototype,
    'value'
  )?.set;
  if (setter) setter.call(inp, text);
  else inp.value = text;
  inp.dispatchEvent(new Event('input', { bubbles: true }));
  const form = inp.closest('form');
  if (form) {
    form.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }));
  }
};

const syncMicBtn = () => {
  if (!isSearching()) {
    document.getElementById('ytmini-mic-btn')?.remove();
    return;
  }

  const bar = document.querySelector(
    'ytm-mobile-topbar-renderer[mode="searching"], header.mobile-topbar-header[data-mode="searching"], ytm-mobile-topbar-renderer, header.mobile-topbar-header'
  );
  if (!bar) return;

  const nativeMic = bar.querySelector(
    '.voice-search-button, .ytSearchboxComponentVoiceSearchButton, button[aria-label*="voice" i], button[aria-label*="vocal" i]'
  );
  if (nativeMic && nativeMic.offsetParent !== null) {
    document.getElementById('ytmini-mic-btn')?.remove();
    return;
  }
  if (document.getElementById('ytmini-mic-btn')) return;

  const btn = document.createElement('button');
  btn.id = 'ytmini-mic-btn';
  btn.type = 'button';
  btn.setAttribute('aria-label', 'Voice search');
  btn.innerHTML =
    '<svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor">' +
    '<path d="M12 14c1.66 0 3-1.34 3-3V5c0-1.66-1.34-3-3-3S9 3.34 9 5v6c0 1.66 1.34 3 3 3zm5.91-3c-.49 0-.9.36-.98.85C16.52 14.2 14.47 16 12 16s-4.52-1.8-4.93-4.15c-.08-.49-.49-.85-.98-.85-.61 0-1.09.54-1 1.14.49 3 2.89 5.35 5.91 5.78V20c0 .55.45 1 1 1s1-.45 1-1v-2.08c3.02-.43 5.42-2.78 5.91-5.78.1-.6-.39-1.14-1-1.14z"/></svg>';
  btn.addEventListener('click', e => {
    e.preventDefault();
    e.stopPropagation();
    window.flutter_inappwebview.callHandler('voiceSearch');
  });
  bar.appendChild(btn);
};

const micObs = new MutationObserver(syncMicBtn);
if (document.documentElement) {
  micObs.observe(document.documentElement, {
    childList: true,
    subtree: true,
    attributes: true,
    attributeFilter: ['mode', 'data-mode', 'style', 'hidden'],
  });
}
document.addEventListener('focusin', syncMicBtn, true);
document.addEventListener('focusout', () => setTimeout(syncMicBtn, 120), true);

document.addEventListener('click', e => {
  const a = e.target.closest('a[href*="/watch"]');
  if (!a) return;
  e.preventDefault();
  e.stopPropagation();
  window.flutter_inappwebview.callHandler('open', a.getAttribute('href'));
}, true);
''';

const visJs = r'''
Object.defineProperty(document, 'hidden', {value: false, writable: false});
Object.defineProperty(document, 'visibilityState', {value: 'visible', writable: false});

window.addEventListener('visibilitychange', function(e) {
  e.stopImmediatePropagation();
}, true);

window.__ms = {};
if (navigator.mediaSession) {
  const orig = navigator.mediaSession.setActionHandler.bind(navigator.mediaSession);
  navigator.mediaSession.setActionHandler = (a, h) => { window.__ms[a] = h; return orig(a, h); };
}
''';

const adBaseJs = r'''
const AD_KEYS = ['adPlacements', 'playerAds', 'adSlots'];
const AD_ITEMS = ['adSlotRenderer', 'promotedSparklesWebRenderer', 'promotedVideoRenderer', 'compactPromotedVideoRenderer', 'bannerPromoRenderer', 'statementBannerRenderer', 'brandVideoSingletonRenderer', 'inFeedAdLayoutRenderer'];
const AD_RE = /adPlacements|playerAds|adSlot|promotedSparkles|promotedVideo|bannerPromo|statementBanner|brandVideo|inFeedAd/;
const isAd = it => it && typeof it === 'object' && (AD_ITEMS.some(k => k in it) || (it.richItemRenderer && it.richItemRenderer.content && AD_ITEMS.some(k => k in it.richItemRenderer.content)));
const prune = o => {
  if (Array.isArray(o)) {
    for (let i = o.length - 1; i >= 0; i--) {
      if (isAd(o[i])) o.splice(i, 1);
      else prune(o[i]);
    }
  } else if (o && typeof o === 'object') {
    AD_KEYS.forEach(k => { if (k in o) delete o[k]; });
    if (o.streamingData && window.__capFmt) window.__capFmt(o.streamingData);
    for (const k in o) prune(o[k]);
  }
  return o;
};

['ytInitialPlayerResponse', 'ytInitialData'].forEach(name => {
  let val;
  Object.defineProperty(window, name, {
    configurable: true,
    get: () => val,
    set: v => { val = prune(v); },
  });
});

const origFetch = window.fetch;
window.fetch = async function (...a) {
  const r = await origFetch.apply(this, a);
  const url = typeof a[0] === 'string' ? a[0] : (a[0] && a[0].url) || '';
  if (!/youtubei\/v1\/(player|next|browse|search)/.test(url)) return r;
  const txt = await r.clone().text();
  const needCap = !!window.__capFmt && url.includes('/player') && txt.includes('"streamingData"');
  if (!needCap && !AD_RE.test(txt)) return r;
  try {
    return new Response(JSON.stringify(prune(JSON.parse(txt))), {status: r.status, statusText: r.statusText, headers: r.headers});
  } catch (_) {
    return r;
  }
};

const adCss = document.createElement('style');
adCss.textContent = `
  ytm-promoted-sparkles-web-renderer, ytm-promoted-video-renderer, ytm-companion-slot, ytm-ad-slot-renderer, ytm-in-feed-ad-layout-renderer, ytm-statement-banner-renderer, ytm-brand-video-singleton-renderer, ytm-banner-promo-renderer, ad-slot-renderer, .ytp-ad-module, .ytp-ad-overlay-container, ytm-rich-item-renderer:has(ytm-ad-slot-renderer), ytm-item-section-renderer:has(ytm-ad-slot-renderer) { display: none !important; }
`;
(document.head || document.documentElement).appendChild(adCss);
''';

const adFeedJs = adBaseJs + r'''
const origPlay = HTMLMediaElement.prototype.play;
HTMLMediaElement.prototype.play = function () {
  if (location.pathname.startsWith('/shorts')) return origPlay.apply(this, arguments);
  return Promise.reject(new DOMException('blocked', 'NotAllowedError'));
};
document.addEventListener('play', e => {
  if (e.target.tagName === 'VIDEO' && !location.pathname.startsWith('/shorts')) e.target.pause();
}, true);
''';

const adJs = adBaseJs + r'''
try { window.__maxH = parseInt(localStorage.getItem('ytmini_maxh') || '0', 10) || 0; }
catch (_) { window.__maxH = 0; }
window.__loadedCap = 0;

window.__effCap = () => {
  if (window.__bg && window.__slave) return 144;
  if (window.__wantMini || document.documentElement.classList.contains('mini')) return 240;
  return window.__maxH | 0;
};

window.__capFmt = sd => {
  try {
    const cap = window.__effCap();
    window.__loadedCap = cap;
    if (!cap) return;
    for (const key of ['adaptiveFormats', 'formats']) {
      const arr = sd[key];
      if (!Array.isArray(arr)) continue;
      const vids = arr.filter(f => f && f.height);
      if (!vids.length) continue;
      let lim = cap;
      if (!vids.some(f => f.height <= lim)) lim = Math.min(...vids.map(f => f.height));
      sd[key] = arr.filter(f => !f.height || f.height <= lim);
    }
  } catch (_) {}
};

const origParse = JSON.parse;
JSON.parse = function (t, rv) {
  const o = origParse.call(this, t, rv);
  if (typeof t !== 'string' || t.length <= 64) return o;
  if (AD_RE.test(t) || (window.__capFmt && t.includes('"streamingData"'))) return prune(o);
  return o;
};

let adTick = null;
const skipAd = () => {
  const p = document.querySelector('.html5-video-player');
  const v = document.querySelector('video');
  if (!p || !v) return;
  if (!p.classList.contains('ad-showing')) {
    if (adTick) { clearInterval(adTick); adTick = null; }
    if (v.__fast) { v.playbackRate = 1; v.__fast = false; }
    return;
  }
  document.querySelectorAll(
    '.ytp-ad-skip-button, .ytp-ad-skip-button-modern, .ytp-skip-ad-button, [class*="skip-button"]'
  ).forEach(b => b.click());
  v.__fast = true;
  v.playbackRate = 16;
  if (isFinite(v.duration)) v.currentTime = v.duration;
  if (!adTick) adTick = setInterval(skipAd, 250);
};

const attachAdObserver = () => {
  const p = document.querySelector('.html5-video-player');
  if (!p || p.__adObs) return !!p;
  p.__adObs = new MutationObserver(skipAd);
  p.__adObs.observe(p, {attributes: true, attributeFilter: ['class']});
  skipAd();
  return true;
};

if (!attachAdObserver()) {
  const bootObs = new MutationObserver(() => {
    if (attachAdObserver()) bootObs.disconnect();
  });
  bootObs.observe(document.documentElement, {childList: true, subtree: true});
}
window.addEventListener('yt-navigate-finish', attachAdObserver);
''';

const playerJs = cleanJs + r'''
const css = document.createElement('style');
css.textContent = `
  html.mini, html.mini body { overflow:hidden !important; background:#000 !important;
                              pointer-events:none !important; }
  html.mini .m-hide { visibility:hidden !important; opacity:0 !important;
                      pointer-events:none !important; }
  html.mini .m-fill { position:fixed !important; inset:0 !important; left:0 !important;
    top:0 !important; width:100vw !important; height:100vh !important;
    max-width:none !important; max-height:none !important; margin:0 !important;
    padding:0 !important; transform:none !important; overflow:hidden !important;
    background:#000 !important; }
  html.mini video.m-fill { position:absolute !important; width:100% !important;
    height:100% !important; object-fit:contain !important; }
  html.mini #bar-ovl { display:none !important; }
  ytm-mobile-topbar-renderer *, header.mobile-topbar-header * {
    visibility:hidden !important; }
  html:not(.mini) video, html:not(.mini) .html5-video-player { touch-action: none !important; }
`;
document.documentElement.appendChild(css);

window.__userPaused = false;
window.__slave = false;
window.__wantMini = false;
window.__bg = !!window.__bg;

const __origPause = HTMLMediaElement.prototype.pause;
const api = () => document.querySelector('.html5-video-player, #movie_player');
const resume = v => {
  const p = api();
  p && p.playVideo ? p.playVideo() : v.play();
};
const pauseV = v => {
  const p = api();
  p && p.pauseVideo ? p.pauseVideo() : v.pause();
};
const isMini = () => document.documentElement.classList.contains('mini');

const QLBL = [[144, 'tiny'], [240, 'small'], [360, 'medium'], [480, 'large'],
  [720, 'hd720'], [1080, 'hd1080'], [1440, 'hd1440'], [2160, 'hd2160']];
const QRANK = {tiny: 144, small: 240, medium: 360, large: 480,
  hd720: 720, hd1080: 1080, hd1440: 1440, hd2160: 2160, highres: 4320};

window.applyQuality = () => {
  const p = api();
  if (!p || !p.setPlaybackQualityRange) return;
  const cap = window.__effCap();
  try {
    if (cap) {
      let q = 'tiny';
      for (const [h, l] of QLBL) if (h <= cap) q = l;
      p.setPlaybackQualityRange('tiny', q);
    } else {
      p.setPlaybackQualityRange('tiny', 'highres');
    }
  } catch (_) {}
};

window.checkCapReload = () => {
  if (window.__bg || location.pathname !== '/watch') return;
  const loaded = window.__loadedCap | 0;
  if (!loaded) return;
  const cap = window.__effCap();
  if (cap && cap <= loaded) return;
  const p = api(), v = document.querySelector('video');
  const id = new URLSearchParams(location.search).get('v');
  if (!p || !v || !id || !p.loadVideoById) return;
  const was = !v.paused && !window.__userPaused;
  window.__loadedCap = cap;
  window.flutter_inappwebview.callHandler('dbg', 'reload cap ' + loaded + '->' + cap);
  p.loadVideoById({videoId: id, startSeconds: v.currentTime});
  if (was) {
    setTimeout(() => {
      const vv = document.querySelector('video');
      if (vv && vv.paused && !window.__userPaused) resume(vv);
    }, 300);
  } else {
    setTimeout(() => window.hardPause(), 900);
  }
};

window.setMaxH = n => {
  n = parseInt(n, 10) || 0;
  window.__maxH = n;
  try { localStorage.setItem('ytmini_maxh', String(n)); } catch (_) {}
  window.applyQuality();
  setTimeout(() => window.checkCapReload(), 250);
};

let desync = 0, fixTry = 0;
const syncUi = () => {
  const v = document.querySelector('video');
  const p = api();
  if (!v || !p || window.__userPaused || window.__slave || window.__bg || isMini()) {
    desync = 0;
    return;
  }
  if (v.seeking || v.readyState < 3 ||
      p.classList.contains('buffering-mode') ||
      p.classList.contains('unstarted-mode')) {
    desync = 0;
    return;
  }
  const st = p.getPlayerState ? p.getPlayerState() : -9;
  const uiPaused = st === 2 || p.classList.contains('paused-mode');
  if (v.paused || !uiPaused) { desync = 0; fixTry = 0; return; }
  if (++desync < 2) return;
  desync = 0;
  window.flutter_inappwebview.callHandler('dbg', 'desync st=' + st + ' try=' + fixTry);
  if (fixTry++ % 2 === 0) {
    ['play', 'playing'].forEach(t => v.dispatchEvent(new Event(t)));
  } else {
    window.__userPaused = true;
    p.pauseVideo && p.pauseVideo();
    setTimeout(() => {
      window.__userPaused = false;
      p.playVideo ? p.playVideo() : v.play();
    }, 40);
  }
};

const forceMuteWeb = () => {
  const v = document.querySelector('video');
  if (!v) return;
  if (!v.muted) v.muted = true;
  if (v.volume !== 0) v.volume = 0;
};

window.hardPause = () => {
  window.__userPaused = true;
  const v = document.querySelector('video');
  if (v) {
    pauseV(v);
    if (!v.paused) __origPause.call(v);
  }
};

const mark = () => {
  const v = document.querySelector('video');
  if (!v) return;
  for (let e = v; e && e !== document.documentElement; e = e.parentElement) {
    if (!e.classList.contains('m-fill')) e.classList.add('m-fill');
    if (e.classList.contains('m-hide')) e.classList.remove('m-hide');
    if (e.parentElement) {
      for (const s of e.parentElement.children) {
        if (s !== e && !s.classList.contains('m-fill') && !s.classList.contains('m-hide')) {
          s.classList.add('m-hide');
        }
      }
    }
  }
};

const unmark = () => document.querySelectorAll('.m-fill, .m-hide')
  .forEach(e => e.classList.remove('m-fill', 'm-hide'));

const resync = () => {
  window.__blocked = false;
  const v = document.querySelector('video');
  if (v && !v.paused && !window.__userPaused && !window.__slave) {
    setTimeout(() => {
      ['play', 'playing'].forEach(t => v.dispatchEvent(new Event(t)));
    }, 120);
  }
  [80, 500, 1100].forEach(t => setTimeout(() =>
    window.dispatchEvent(new Event('resize')), t));
  [250, 700].forEach(t => setTimeout(() => { desync = 1; syncUi(); }, t));
};

window.setMini = on => {
  window.__wantMini = !!on;
  const v = document.querySelector('video');
  if (v && !window.__slave) window.__userPaused = v.paused;
  if (on) {
    mark();
    document.documentElement.classList.add('mini');
  } else {
    document.documentElement.classList.remove('mini');
    unmark();
    resync();
  }
  setTimeout(() => {
    window.applyQuality();
    window.checkCapReload();
  }, 60);
};

window.fixPlayerLayout = () => {
  if (isMini() || location.pathname !== '/watch') return;
  mark();
  requestAnimationFrame(() => {
    unmark();
    resync();
  });
};

window.togglePlay = () => {
  const v = document.querySelector('video');
  if (!v) return;
  if (v.paused) {
    window.__userPaused = false;
    resume(v);
  } else {
    window.hardPause();
  }
};

window.nativeState = () => {
  const v = document.querySelector('video');
  return v ? v.currentTime.toFixed(2) + '|' + (v.paused ? 0 : 1) : '0|0';
};

window.slave = on => {
  window.__slave = on;
  if (on) forceMuteWeb();
  setTimeout(() => window.applyQuality(), 0);
};

window.slaveSync = (pos, playing, tight = false, id = '') => {
  const v = document.querySelector('video');
  if (!v) return;

  if (window.__bg) {
    window.__slave = true;
    forceMuteWeb();
    window.__userPaused = true;
    if (!v.paused) {
      pauseV(v);
      if (!v.paused) __origPause.call(v);
    }
    return;
  }

  const cur = new URLSearchParams(location.search).get('v') || '';
  if (id && cur && cur !== id) return;
  window.__slave = true;
  forceMuteWeb();
  window.__userPaused = !playing;

  const diff = pos - v.currentTime;
  const snapThresh = tight ? 0.45 : 3.5;
  if (Math.abs(diff) > snapThresh) {
    v.currentTime = pos;
    v.playbackRate = 1.0;
  } else if (Math.abs(diff) > 0.25 && playing) {
    v.playbackRate = Math.max(0.92, Math.min(1.08, 1.0 + diff * 0.25));
  } else {
    v.playbackRate = 1.0;
  }

  if (playing && v.paused && !v.ended) {
    resume(v);
  } else if (!playing && !v.paused) {
    pauseV(v);
    if (!v.paused) __origPause.call(v);
  }
};

window.unslave = (pos, playing) => {
  const v = document.querySelector('video');
  window.__slave = false;
  window.__userPaused = !playing;
  if (!v) return;
  v.playbackRate = 1.0;
  if (Math.abs(v.currentTime - pos) > 0.4) {
    v.currentTime = pos;
  }
  v.muted = false;
  v.volume = 1;
  const p = api();
  if (p && p.unMute) { p.unMute(); p.setVolume(100); }
  if (playing) {
    resume(v);
  } else {
    window.hardPause();
  }
  window.__blocked = false;
  resync();

  const t0 = Date.now();
  [350, 1000].forEach(t => setTimeout(() => {
    const vv = document.querySelector('video'), q = api();
    if (!vv) return;
    const want = pos + (playing ? (Date.now() - t0) / 1000 : 0);
    if (Math.abs(vv.currentTime - want) > 2.5) {
      if (q && q.seekTo) q.seekTo(want, true);
      else vv.currentTime = want;
    }
  }, t));
  setTimeout(() => {
    window.applyQuality();
    window.checkCapReload();
  }, 1300);
};

const notifyReady = v => {
  if (!window.__rdy && v && !v.paused && v.readyState > 2) {
    window.__rdy = true;
    window.flutter_inappwebview.callHandler('ready');
  }
};

document.addEventListener('loadstart', e => {
  if (e.target.tagName === 'VIDEO' && window.__slave) {
    forceMuteWeb();
  }
}, true);

document.addEventListener('play', e => {
  const v = e.target;
  if (v.tagName !== 'VIDEO') return;
  if (window.__bg && window.__slave) {
    window.__userPaused = true;
    __origPause.call(v);
    return;
  }
  window.__userPaused = false;
  if (window.__wantMini && !isMini()) {
    mark();
    document.documentElement.classList.add('mini');
  } else if (isMini()) {
    mark();
  }
  if (window.__slave) forceMuteWeb();
  notifyReady(v);
}, true);

document.addEventListener('playing', e => {
  if (e.target.tagName === 'VIDEO') {
    if (window.__slave) forceMuteWeb();
    notifyReady(e.target);
  }
}, true);

document.addEventListener('pause', e => {
  const v = e.target;
  if (v.tagName !== 'VIDEO' || location.pathname !== '/watch') return;
  if ((isMini() || window.__bg) && !window.__userPaused && !v.ended && v.readyState >= 3) {
    resume(v);
  }
}, true);

document.addEventListener('volumechange', e => {
  const v = e.target;
  if (v.tagName !== 'VIDEO' || location.pathname !== '/watch') return;
  if (window.__slave) {
    forceMuteWeb();
  } else if (v.muted || v.volume < 1) {
    v.muted = false;
    v.volume = 1;
  }
}, true);

HTMLMediaElement.prototype.pause = function () {
  const guard = (isMini() || window.__bg) && !window.__userPaused
    && !this.ended && location.pathname === '/watch';
  if (guard) {
    window.__blocked = true;
    return;
  }
  return __origPause.apply(this, arguments);
};

window.__barH = 0;
let barObs = null;
let observedBar = null;
const attachBarObserver = () => {
  if (location.pathname !== '/watch' || isMini() || window.__bg) return;
  const el = document.querySelector('header.mobile-topbar-header, ytm-mobile-topbar-renderer');
  if (!el || el === observedBar) return;
  observedBar = el;
  if (barObs) barObs.disconnect();
  barObs = new ResizeObserver(entries => {
    if (window.__bg || isMini() || location.pathname !== '/watch') return;
    for (const entry of entries) {
      const h = entry.contentRect.height;
      if (h > 0 && Math.abs(h - window.__barH) > 0.5) {
        window.__barH = h;
        window.flutter_inappwebview.callHandler('bar', h);
      }
    }
  });
  barObs.observe(el);
};

const AX = () => innerWidth - 42;
const AY = () => innerHeight - 49;
const ovl = document.createElement('div');
ovl.id = 'bar-ovl';
ovl.style.cssText = 'position:fixed;left:0;right:0;bottom:0;height:90px;'
  + 'z-index:2147483000;background:transparent;display:none';
document.body.appendChild(ovl);

const barAt = () => {
  ovl.style.pointerEvents = 'none';
  let el = document.elementFromPoint(innerWidth / 2, AY());
  ovl.style.pointerEvents = '';
  for (let i = 0; el && i < 4; i++, el = el.parentElement) {
    const t = el.textContent;
    if (t && t.length < 300 && /în continuare|up next|далее/i.test(t)) return true;
  }
  return false;
};

ovl.addEventListener('click', e => {
  e.stopPropagation();
  ovl.style.pointerEvents = 'none';
  const t = document.elementFromPoint(AX(), AY());
  ovl.style.pointerEvents = '';
  t && t.dispatchEvent(new MouseEvent('click', {bubbles: true, cancelable: true}));
});

let ovlCheckTimer = null;
const scheduleOvlCheck = () => {
  if (ovlCheckTimer || window.__bg || location.pathname !== '/watch') return;
  ovlCheckTimer = setTimeout(() => {
    ovlCheckTimer = null;
    if (window.__bg || location.pathname !== '/watch') {
      ovl.style.display = 'none';
      return;
    }
    attachBarObserver();
    ovl.style.display = !isMini() && barAt() ? 'block' : 'none';
  }, 300);
};

const uiObs = new MutationObserver(() => {
  if (!window.__bg && location.pathname === '/watch') scheduleOvlCheck();
});
uiObs.observe(document.documentElement, {childList: true, subtree: true});

let sy = null, sx = 0, dragging = false;
const inVideo = t => {
  const v = document.querySelector('video');
  if (!v) return false;
  const r = v.getBoundingClientRect();
  return t.clientX >= r.left && t.clientX <= r.right && t.clientY >= r.top && t.clientY <= r.bottom;
};
const onMove = e => {
  if (sy === null) return;
  const t = e.touches[0];
  const dy = t.clientY - sy, dx = t.clientX - sx;
  if (!dragging && dy > 12 && dy > Math.abs(dx) * 1.5) dragging = true;
  if (dragging) e.preventDefault();
};
const endTouch = () => {
  document.removeEventListener('touchmove', onMove, {capture: true});
  sy = null;
  dragging = false;
};
document.addEventListener('touchstart', e => {
  if (location.pathname !== '/watch' || isMini() || e.touches.length !== 1) return;
  const t = e.touches[0];
  if (inVideo(t)) {
    sy = t.clientY;
    sx = t.clientX;
    dragging = false;
    document.addEventListener('touchmove', onMove, {capture: true, passive: false});
  } else {
    sy = null;
  }
}, {capture: true, passive: true});

document.addEventListener('touchend', e => {
  if (sy === null) return;
  const dy = e.changedTouches[0].clientY - sy;
  const wasDrag = dragging;
  endTouch();
  if (wasDrag && dy > 90) {
    if (document.fullscreenElement) document.exitFullscreen();
    else window.flutter_inappwebview.callHandler('minimize');
  }
}, {capture: true, passive: true});
document.addEventListener('touchcancel', endTouch, {capture: true, passive: true});

const getPlaylistTarget = (dir) => {
  const params = new URLSearchParams(location.search);
  const listId = params.get('list');
  if (!listId) return null;

  const curVid = params.get('v') || '';
  const curIdx = parseInt(params.get('index') || '-1', 10);

  const anchors = Array.from(
    document.querySelectorAll('ytm-playlist-panel-renderer a[href*="/watch"], a[href*="/watch"][href*="list="]')
  );
  const items = [];
  const seen = new Set();

  for (const a of anchors) {
    const href = a.getAttribute('href');
    if (!href) continue;
    try {
      const u = new URL(href, location.origin);
      if (u.searchParams.get('list') !== listId) continue;
      const v = u.searchParams.get('v');
      if (!v) continue;
      const idx = parseInt(u.searchParams.get('index') || '-1', 10);
      const key = idx > 0 ? `${v}#${idx}` : v;
      if (seen.has(key)) continue;
      seen.add(key);
      items.push({ v, idx, href: u.pathname + u.search, el: a });
    } catch (_) {}
  }

  if (items.length > 0) {
    let pos = -1;
    if (curIdx > 0) {
      pos = items.findIndex(it => it.idx === curIdx && (!curVid || it.v === curVid));
    }
    if (pos === -1 && curVid) {
      pos = items.findIndex(it => it.v === curVid);
    }

    const targetPos = pos === -1 ? (dir > 0 ? 0 : -1) : pos + dir;
    if (targetPos >= 0 && targetPos < items.length) {
      return { type: 'dom', ...items[targetPos] };
    }
  }

  const p = api();
  if (p && typeof p.getPlaylist === 'function' && typeof p.getPlaylistIndex === 'function') {
    const pl = p.getPlaylist();
    const pIdx = p.getPlaylistIndex();
    if (Array.isArray(pl) && pl.length > 0 && typeof pIdx === 'number') {
      const nextIdx = pIdx + dir;
      if (nextIdx >= 0 && nextIdx < pl.length) {
        return {
          type: 'player',
          index: nextIdx,
          v: pl[nextIdx],
          href: `/watch?v=${encodeURIComponent(pl[nextIdx])}&list=${encodeURIComponent(listId)}&index=${nextIdx + 1}`,
        };
      }
    }
  }

  return { type: 'none' };
};

const NEXT_SELS = [
  'ytm-compact-autoplay-renderer a[href*="/watch"]',
  'ytm-watch-next-secondary-results-renderer ytm-video-with-context-renderer a[href*="/watch"]',
  'ytm-watch-next-secondary-results-renderer a[href*="/watch"]',
  'a[href*="/watch"]',
];
const getNextVideoId = () => {
  const curVid = new URLSearchParams(location.search).get('v') || '';
  const pl = getPlaylistTarget(1);
  if (pl && pl.v && pl.v !== curVid) return pl.v;
  for (const sel of NEXT_SELS) {
    for (const a of document.querySelectorAll(sel)) {
      try {
        const v = new URL(a.getAttribute('href'), location.origin).searchParams.get('v');
        if (v && v !== curVid) return v;
      } catch (_) {}
    }
  }
  return '';
};

const goPlaylist = (target, dir) => {
  const startVid = new URLSearchParams(location.search).get('v') || '';

  if (target.type === 'dom') {
    const wasMini = isMini();
    if (wasMini) unmark();
    target.el.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
    if (wasMini) mark();

    setTimeout(() => {
      const nowVid = new URLSearchParams(location.search).get('v') || '';
      if (nowVid === startVid && target.href) {
        location.assign(target.href);
      }
    }, 450);
    return;
  }

  if (target.type === 'player') {
    const p = api();
    if (p && typeof p.playVideoAt === 'function') {
      p.playVideoAt(target.index);
    }
    setTimeout(() => {
      const nowVid = new URLSearchParams(location.search).get('v') || '';
      if (nowVid === startVid && target.href) {
        location.assign(target.href);
      }
    }, 450);
    return;
  }

  const p = api();
  if (dir > 0) {
    if (p && p.nextVideo) p.nextVideo();
    else if (window.__ms.nexttrack) window.__ms.nexttrack();
  } else {
    if (p && p.previousVideo) p.previousVideo();
    else if (window.__ms.previoustrack) window.__ms.previoustrack();
  }
};

const navClick = (el, href) => {
  const want = new URL(href, location.origin).searchParams.get('v') || '';
  window.__rdy = false;
  const wasMini = isMini();
  if (wasMini) unmark();
  el.dispatchEvent(new MouseEvent('click', {bubbles: true, cancelable: true}));
  if (wasMini) mark();
  setTimeout(() => {
    if ((new URLSearchParams(location.search).get('v') || '') !== want) location.assign(href);
  }, 700);
};

window.spaGo = href => {
  const a = document.createElement('a');
  a.href = href;
  a.style.cssText = 'position:fixed;left:-9px;top:-9px;width:1px;height:1px;opacity:0';
  document.body.appendChild(a);
  navClick(a, href);
  a.remove();
};

const gotoVideo = id => {
  const cur = new URLSearchParams(location.search).get('v') || '';
  if (!id || id === cur) return;
  const pl = getPlaylistTarget(1);
  if (pl && pl.type !== 'none' && pl.v === id) { goPlaylist(pl, 1); return; }
  const a = Array.from(document.querySelectorAll('a[href*="/watch"]')).find(el => {
    try { return new URL(el.getAttribute('href'), location.origin).searchParams.get('v') === id; }
    catch (_) { return false; }
  });
  if (a) navClick(a, a.getAttribute('href'));
  else window.spaGo('/watch?v=' + encodeURIComponent(id));
};

window.mediaCmd = (c, x) => {
  const v = document.querySelector('video');
  if (!v) return;
  if (c === 'play') { window.__userPaused = false; resume(v); }
  else if (c === 'pause') window.hardPause();
  else if (c === 'seek') v.currentTime = x;
  else if (c === 'rel') v.currentTime = Math.max(0, v.currentTime + x);
  else if (c === 'next') {
    const pt = getPlaylistTarget(1);
    if (pt && pt.type !== 'none') { goPlaylist(pt, 1); return; }
    const nextId = getNextVideoId();
    if (nextId) { gotoVideo(nextId); return; }
    const h = window.__ms.nexttrack, p = api();
    if (h) h();
    else if (p && p.nextVideo) p.nextVideo();
    else if (isFinite(v.duration)) v.currentTime = v.duration;
  } else if (c === 'goto') {
    gotoVideo(x);
  } else if (c === 'prev') {
    const plTarget = getPlaylistTarget(-1);
    if (plTarget) {
      if (v.currentTime > 4) {
        v.currentTime = 0;
      } else if (plTarget.type !== 'none') {
        goPlaylist(plTarget, -1);
      } else {
        v.currentTime = 0;
      }
      return;
    }
    const h = window.__ms.previoustrack;
    if (h) h();
    else v.currentTime = 0;
  }
};

const pickArt = m => {
  const list = m && m.artwork;
  if (!list || !list.length) return '';
  let best = null, bw = 1e9, mx = list[list.length - 1], mw = 0;
  for (const a of list) {
    const w = parseInt((a.sizes || '').split('x')[0], 10) || 0;
    if (w >= 256 && w < bw) { best = a; bw = w; }
    if (w >= mw) { mx = a; mw = w; }
  }
  return (best || mx).src;
};

const reportMedia = () => {
  const v = document.querySelector('video');
  if (!v || location.pathname !== '/watch') return;
  const m = navigator.mediaSession && navigator.mediaSession.metadata;
  window.flutter_inappwebview.callHandler('media', {
    id: new URLSearchParams(location.search).get('v') || '',
    nextId: getNextVideoId(),
    title: (m && m.title) || document.title.replace(/ - YouTube$/, ''),
    artist: (m && m.artist) || '',
    art: pickArt(m),
    pos: v.currentTime,
    dur: isFinite(v.duration) ? v.duration : 0,
    playing: !v.paused && !v.ended,
  });
};

['yt-navigate-finish', 'loadedmetadata', 'play', 'pause', 'ended', 'seeked'].forEach(ev => {
  document.addEventListener(ev, e => {
    if (ev === 'yt-navigate-finish') {
      fixTry = 0;
      if (window.__slave) forceMuteWeb();
      else scheduleOvlCheck();
      reportMedia();
    } else if (e.target && e.target.tagName === 'VIDEO') {
      if (window.__slave) forceMuteWeb();
      if (ev === 'ended' && window.__slave) {
        const endedVid = new URLSearchParams(location.search).get('v') || '';
        setTimeout(() => {
          const nowVid = new URLSearchParams(location.search).get('v') || '';
          if (nowVid === endedVid) window.mediaCmd('next');
        }, 150);
      }
      reportMedia();
    }
    if (ev === 'yt-navigate-finish' || ev === 'loadedmetadata') {
      setTimeout(() => window.applyQuality(), 400);
    }
  }, true);
});

let lastQ = '';
setInterval(() => {
  if (location.pathname !== '/watch') return;
  if (window.__bg && window.__slave) return;
  const v = document.querySelector('video');
  if (!v) return;
  if (!isMini() && !window.__bg) syncUi();
  if (window.__wantMini && !isMini()) {
    mark();
    document.documentElement.classList.add('mini');
  }
  const p = api();
  if (window.__slave) {
    forceMuteWeb();
  } else if (v.muted && p && p.unMute) {
    p.unMute();
    p.setVolume(100);
  }

  const cap = window.__effCap();
  const q = p && p.getPlaybackQuality ? p.getPlaybackQuality() : '';
  if (q !== lastQ) {
    lastQ = q;
    window.flutter_inappwebview.callHandler('dbg', 'q=' + q + ' cap=' + cap);
  }
  if (cap && q && QRANK[q] && QRANK[q] > cap) window.applyQuality();

  notifyReady(v);
  reportMedia();
}, 1000);
''';

class Home extends StatefulWidget {
  const Home({super.key});
  @override
  State<Home> createState() => _HomeState();
}

class _HomeState extends State<Home> with WidgetsBindingObserver {
  static const home = 'https://m.youtube.com/';
  static const pip = MethodChannel('pip');
  static const voice = MethodChannel('voice');

  static const double _miniMarginX = 8.0;
  static const double _miniMarginTop = 10.0;
  static const double _miniMarginBottom = 64.0;
  static const double _miniMinWidth = 150.0;

  static const _qualityOptions = [0, 144, 240, 360, 480, 720, 1080];

  final GlobalKey _playerWebKey = GlobalKey();

  Mode mode = Mode.off;
  Mode modeBeforePip = Mode.off;
  RouteState _routeState = RouteState.idle;
  int _opGen = 0;

  String? vid;
  String? nextVid;
  String? _prefetchedVid;
  bool ready = false;
  bool inPip = false;
  bool appBg = false;
  bool isFullscreen = false;
  double barH = 0;

  int fullCap = 0;
  bool _capSynced = false;

  String? _expectId;
  DateTime _expectUntil = DateTime(0);
  bool _playerOnWatch = false;

  MiniCorner miniCorner = MiniCorner.bottomRight;
  double miniWidth = 240.0;
  final ValueNotifier<Offset> _dragOffset = ValueNotifier(Offset.zero);
  final ValueNotifier<Rect?> _resizePreview = ValueNotifier(null);
  bool _resizeActive = false;
  Rect? _gestureStartRect;
  Offset? _gestureStartFocal;
  Rect? _lastDragRect;

  String? failedFor;
  int _nativeFails = 0;
  bool _routing = false, _again = false;
  Timer? _slaveTimer;
  Timer? _bgTimer;
  Timer? _readyTimer;
  Timer? _curPrefetchTimer;
  Timer? _nextFallbackTimer;

  bool get wantNative => appBg && !inPip;
  bool get _isCompactUi => mode == Mode.mini || inPip;

  int _nextGen() => ++_opGen;
  bool _isStale(int gen) => !mounted || gen != _opGen;

  final _playerSettings = InAppWebViewSettings(
    allowsInlineMediaPlayback: true,
    mediaPlaybackRequiresUserGesture: false,
    useShouldOverrideUrlLoading: true,
    allowBackgroundAudioPlaying: true,
    algorithmicDarkeningAllowed: true,
    hardwareAcceleration: true,
    rendererPriorityPolicy: RendererPriorityPolicy(
      rendererRequestedPriority: RendererPriority.RENDERER_PRIORITY_IMPORTANT,
      waivedWhenNotVisible: false,
    ),
    contentBlockers: _blockers(),
  );

  final _mainSettings = InAppWebViewSettings(
    allowsInlineMediaPlayback: true,
    mediaPlaybackRequiresUserGesture: false,
    useShouldOverrideUrlLoading: true,
    algorithmicDarkeningAllowed: true,
    hardwareAcceleration: true,
    rendererPriorityPolicy: RendererPriorityPolicy(
      rendererRequestedPriority: RendererPriority.RENDERER_PRIORITY_BOUND,
      waivedWhenNotVisible: true,
    ),
    contentBlockers: _blockers(),
  );

  final _mainScripts = UnmodifiableListView<UserScript>([
    UserScript(
        source: adFeedJs,
        injectionTime: UserScriptInjectionTime.AT_DOCUMENT_START),
    UserScript(
        source: mainJs,
        injectionTime: UserScriptInjectionTime.AT_DOCUMENT_END),
  ]);

  final _playerScripts = UnmodifiableListView<UserScript>([
    UserScript(
        source: visJs,
        injectionTime: UserScriptInjectionTime.AT_DOCUMENT_START),
    UserScript(
        source: adJs,
        injectionTime: UserScriptInjectionTime.AT_DOCUMENT_START),
    UserScript(
        source: playerJs,
        injectionTime: UserScriptInjectionTime.AT_DOCUMENT_END),
  ]);

  late final PullToRefreshController _pullToRefresh = PullToRefreshController(
    settings: PullToRefreshSettings(
      color: const Color(0xFFFF0033),
      backgroundColor: const Color(0xFF212121),
    ),
    onRefresh: () async {
      await mainCtl?.reload();
    },
  );

  late final Widget _mainWeb = InAppWebView(
    initialUrlRequest: URLRequest(url: WebUri(home)),
    initialSettings: _mainSettings,
    initialUserScripts: _mainScripts,
    pullToRefreshController: _pullToRefresh,
    shouldOverrideUrlLoading: blockApp,
    onLoadStop: (c, _) async {
      await _pullToRefresh.endRefreshing();
    },
    onReceivedError: (c, _, __) async {
      await _pullToRefresh.endRefreshing();
    },
    onProgressChanged: (c, progress) {
      if (progress == 100) {
        _pullToRefresh.endRefreshing();
      }
    },
    onWebViewCreated: (c) {
      mainCtl = c;
      c.addJavaScriptHandler(
        handlerName: 'open',
        callback: (a) async {
          await open(a[0].toString());
        },
      );
      c.addJavaScriptHandler(
        handlerName: 'voiceSearch',
        callback: (_) async {
          await _startVoiceSearch();
        },
      );
    },
  );

  late final Widget _playerWeb = InAppWebView(
    key: _playerWebKey,
    initialUrlRequest: URLRequest(url: WebUri('about:blank')),
    initialSettings: _playerSettings,
    initialUserScripts: _playerScripts,
    shouldOverrideUrlLoading: blockApp,
    onEnterFullscreen: (_) => _enterFullscreen(),
    onExitFullscreen: (_) => _exitFullscreen(),
    onLoadStop: (c, url) async {
      await _syncPlayerJsFlags();
      if (!_capSynced && (url?.host.endsWith('youtube.com') ?? false)) {
        final r = await c.evaluateJavascript(source: 'window.__maxH | 0');
        final n = int.tryParse('$r') ?? 0;
        _capSynced = true;
        if (mounted && n != fullCap) setState(() => fullCap = n);
      }
    },
    onWebViewCreated: (c) {
      playerCtl = c;
      c.addJavaScriptHandler(
        handlerName: 'minimize',
        callback: (_) async {
          await minimize();
        },
      );
      c.addJavaScriptHandler(
        handlerName: 'ready',
        callback: (_) async {
          _readyTimer?.cancel();
          if (!ready && mounted) setState(() => ready = true);
        },
      );
      c.addJavaScriptHandler(
        handlerName: 'media',
        callback: (a) async {
          onMedia(a[0] as Map);
        },
      );
      c.addJavaScriptHandler(
        handlerName: 'bar',
        callback: (a) async {
          final h = (a[0] as num).toDouble();
          if ((h - barH).abs() > 0.5 && mounted) setState(() => barH = h);
        },
      );
      c.addJavaScriptHandler(
        handlerName: 'dbg',
        callback: (a) async {
          _diag('WEB', '${a[0]}');
        },
      );
    },
  );

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);
    audio.onNativeTrackFinished = _advanceNativeImmediately;
    audio.onNativeAdvanced = _onNativeAdvanced;
    pip.setMethodCallHandler((call) async {
      if (call.method == 'pip') await onPip(call.arguments as bool);
    });
  }

  @override
  void didChangeDependencies() {
    super.didChangeDependencies();
    final dark = Theme.of(context).brightness == Brightness.dark;
    final icons = dark ? Brightness.light : Brightness.dark;
    SystemChrome.setSystemUIOverlayStyle(SystemUiOverlayStyle(
      statusBarColor: Colors.transparent,
      statusBarIconBrightness: icons,
      systemNavigationBarColor: Colors.transparent,
      systemNavigationBarIconBrightness: icons,
      systemNavigationBarContrastEnforced: false,
    ));
  }

  @override
  void dispose() {
    _nextGen();
    audio.onNativeTrackFinished = null;
    audio.onNativeAdvanced = null;
    WidgetsBinding.instance.removeObserver(this);
    _slaveTimer?.cancel();
    _bgTimer?.cancel();
    _readyTimer?.cancel();
    _curPrefetchTimer?.cancel();
    _nextFallbackTimer?.cancel();
    _dragOffset.dispose();
    _resizePreview.dispose();
    _pullToRefresh.dispose();
    unawaited(_exitFullscreen());
    unawaited(audio.disposeHandler());
    super.dispose();
  }

  Future<void> _startVoiceSearch() async {
    try {
      if (!await Permission.microphone.request().isGranted) return;
      final spoken = await voice.invokeMethod<String>('recognize');
      if (!mounted || spoken == null || spoken.trim().isEmpty) return;
      final escaped = spoken
          .trim()
          .replaceAll(r'\', r'\\')
          .replaceAll("'", r"\'")
          .replaceAll('\n', ' ');
      await mainCtl?.evaluateJavascript(
        source:
        "window.__applyVoiceQuery && window.__applyVoiceQuery('$escaped');",
      );
    } catch (e) {
      debugPrint('[voice] indisponibil: $e');
    }
  }

  Future<void> _syncPlayerJsFlags() async {
    if (mode == Mode.off) return;
    await playerCtl?.evaluateJavascript(
      source:
      'window.__bg = $appBg; window.__wantMini = $_isCompactUi; slave(${audio.native}); window.applyQuality && applyQuality();',
    );
  }

  Future<void> _pickQuality() async {
    final sel = await showModalBottomSheet<int>(
      context: context,
      builder: (c) => SafeArea(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            const Padding(
              padding: EdgeInsets.all(12),
              child: Text('Calitate maximă (ecran complet)',
                  style: TextStyle(fontWeight: FontWeight.w600)),
            ),
            for (final h in _qualityOptions)
              ListTile(
                dense: true,
                title: Text(h == 0 ? 'Auto (fără limită)' : '${h}p'),
                trailing: h == fullCap ? const Icon(Icons.check) : null,
                onTap: () => Navigator.pop(c, h),
              ),
          ],
        ),
      ),
    );
    if (sel == null || !mounted) return;
    setState(() => fullCap = sel);
    await playerCtl?.evaluateJavascript(source: 'setMaxH($sel)');
  }

  Future<void> _showDiagLog() async {
    final text = _diagReadTail(200).join('\n');
    if (!mounted) return;
    await showDialog<void>(
      context: context,
      builder: (c) => AlertDialog(
        title: const Text('Jurnal diagnostic'),
        content: SizedBox(
          width: double.maxFinite,
          child: SingleChildScrollView(
            reverse: true,
            child: SelectableText(
              text.isEmpty ? '(gol)' : text,
              style: const TextStyle(fontFamily: 'monospace', fontSize: 9),
            ),
          ),
        ),
        actions: [
          TextButton(
            onPressed: () async {
              await Clipboard.setData(
                  ClipboardData(text: _diagReadTail(500).join('\n')));
              if (c.mounted) Navigator.pop(c);
            },
            child: const Text('Copiază 500'),
          ),
          TextButton(
            onPressed: () async {
              await Clipboard.setData(
                  ClipboardData(text: _diagReadTail(2000).join('\n')));
              if (c.mounted) Navigator.pop(c);
            },
            child: const Text('Copiază 2000'),
          ),
          TextButton(
            onPressed: () {
              _diagClear();
              Navigator.pop(c);
            },
            child: const Text('Șterge'),
          ),
          TextButton(
            onPressed: () => Navigator.pop(c),
            child: const Text('Închide'),
          ),
        ],
      ),
    );
  }

  Widget _qualityBtn() => Material(
    color: const Color(0xB3303030),
    shape: const StadiumBorder(),
    child: InkWell(
      customBorder: const StadiumBorder(),
      onTap: _pickQuality,
      onLongPress: _showDiagLog,
      child: Padding(
        padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 5),
        child: Text(
          fullCap == 0 ? 'Auto' : '${fullCap}p',
          style: const TextStyle(color: Colors.white, fontSize: 12),
        ),
      ),
    ),
  );

  Future<void> _enterFullscreen() async {
    isFullscreen = true;
    await SystemChrome.setEnabledSystemUIMode(SystemUiMode.immersiveSticky);
    await SystemChrome.setPreferredOrientations([
      DeviceOrientation.landscapeLeft,
      DeviceOrientation.landscapeRight,
    ]);
  }

  Future<void> _exitFullscreen() async {
    if (!isFullscreen) return;
    isFullscreen = false;
    await SystemChrome.setEnabledSystemUIMode(SystemUiMode.edgeToEdge);
    await SystemChrome.setPreferredOrientations([
      DeviceOrientation.portraitUp,
    ]);
    await playerCtl?.evaluateJavascript(source: '''
      window.scrollTo(0, 0);
      [100, 350, 800].forEach(t => setTimeout(() => {
        window.scrollTo(0, 0);
        window.fixPlayerLayout && window.fixPlayerLayout();
      }, t));
    ''');
  }

  double _maxMiniWidth(double screenW) =>
      max(_miniMinWidth, min(screenW - _miniMarginX * 2, 360.0));

  Rect _cornerRect(MiniCorner corner, double width, double w, double h) {
    final cw = width.clamp(_miniMinWidth, _maxMiniWidth(w));
    final ch = cw * 9 / 16;
    final left =
    (corner == MiniCorner.topLeft || corner == MiniCorner.bottomLeft)
        ? _miniMarginX
        : max(_miniMarginX, w - cw - _miniMarginX);
    final top = (corner == MiniCorner.topLeft || corner == MiniCorner.topRight)
        ? _miniMarginTop
        : max(_miniMarginTop, h - ch - _miniMarginBottom);
    return Rect.fromLTWH(left, top, cw, ch);
  }

  Rect _committedRect(double w, double h) =>
      _cornerRect(miniCorner, miniWidth, w, h);

  void _resetGestures() {
    _dragOffset.value = Offset.zero;
    _resizePreview.value = null;
    _resizeActive = false;
    _gestureStartRect = null;
    _gestureStartFocal = null;
    _lastDragRect = null;
  }

  void _onMiniScaleStart(ScaleStartDetails d, double w, double h) {
    _gestureStartRect = _committedRect(w, h);
    _gestureStartFocal = d.focalPoint;
    _resizeActive = false;
    _lastDragRect = _gestureStartRect;
    _dragOffset.value = Offset.zero;
    _resizePreview.value = null;
  }

  void _onMiniScaleUpdate(ScaleUpdateDetails d, double w, double h) {
    final start = _gestureStartRect;
    final focal0 = _gestureStartFocal;
    if (start == null || focal0 == null) return;

    final newW =
    (start.width * d.scale).clamp(_miniMinWidth, _maxMiniWidth(w));
    final newH = newW * 9 / 16;
    if ((newW - start.width).abs() > 1) _resizeActive = true;

    final relX = (focal0.dx - start.left) / start.width;
    final relY = (focal0.dy - start.top) / start.height;

    final maxLeft = max(_miniMarginX, w - newW - _miniMarginX);
    final maxTop = max(_miniMarginTop, h - newH - _miniMarginBottom);
    final left = (d.focalPoint.dx - relX * newW).clamp(_miniMarginX, maxLeft);
    final top = (d.focalPoint.dy - relY * newH).clamp(_miniMarginTop, maxTop);
    final current = Rect.fromLTWH(left, top, newW, newH);
    _lastDragRect = current;

    if (_resizeActive) {
      if (_dragOffset.value != Offset.zero) _dragOffset.value = Offset.zero;
      _resizePreview.value = current;
    } else {
      _dragOffset.value = Offset(left - start.left, top - start.top);
    }
  }

  void _onMiniScaleEnd(ScaleEndDetails d, double w, double h) {
    final rect = _lastDragRect ?? _committedRect(w, h);
    final vx = d.velocity.pixelsPerSecond.dx;
    final vy = d.velocity.pixelsPerSecond.dy;

    final projectedCenterX = rect.center.dx + vx * 0.15;
    final projectedCenterY = rect.center.dy + vy * 0.15;

    final isLeft = projectedCenterX < w / 2;
    final isTop = projectedCenterY < h / 2;

    final targetCorner = switch ((isTop, isLeft)) {
      (true, true) => MiniCorner.topLeft,
      (true, false) => MiniCorner.topRight,
      (false, true) => MiniCorner.bottomLeft,
      (false, false) => MiniCorner.bottomRight,
    };

    _resetGestures();
    setState(() {
      miniCorner = targetCorner;
      miniWidth = rect.width;
    });
  }

  void _onGripStart(double w, double h) {
    _resizeActive = true;
    _dragOffset.value = Offset.zero;
    _resizePreview.value = _committedRect(w, h);
  }

  void _onGripUpdate(
      DragUpdateDetails d, bool isLeftCorner, double w, double h) {
    final delta = isLeftCorner ? d.delta.dx : -d.delta.dx;
    final base = _resizePreview.value?.width ?? miniWidth;
    final newW = (base + delta).clamp(_miniMinWidth, _maxMiniWidth(w));
    _resizePreview.value = _cornerRect(miniCorner, newW, w, h);
  }

  void _onGripEnd() {
    final preview = _resizePreview.value;
    _resetGestures();
    if (preview != null) {
      setState(() => miniWidth = preview.width);
    }
  }

  Future<void> syncRoute() async {
    _nextGen();
    if (_routing) {
      _again = true;
      return;
    }
    _routing = true;
    try {
      do {
        _again = false;
        final curGen = _opGen;
        final wantN = mode != Mode.off && wantNative && failedFor != vid;
        if (wantN && !audio.native) {
          _routeState = RouteState.toNative;
          await toNative(curGen);
        } else if (!wantN && audio.native) {
          _routeState = RouteState.toWeb;
          await toWeb(curGen);
        }
        if (!_isStale(curGen)) {
          _routeState = mode == Mode.off
              ? RouteState.idle
              : (audio.native ? RouteState.native : RouteState.web);
        }
      } while (_again && mounted);
    } catch (e) {
      _diag('ROUTE', 'syncRoute EROARE: $e');
    } finally {
      _routing = false;
    }
  }

  Future<({Duration pos, bool playing})> _webState() async {
    final r = await playerCtl
        ?.evaluateJavascript(source: 'nativeState()')
        .timeout(const Duration(seconds: 3));
    if (r == null) throw StateError('pagina playerului nu e gata');
    final p = r.toString().replaceAll('"', '').split('|');
    final secs = double.tryParse(p[0]) ?? 0;
    return (
    pos: Duration(milliseconds: (secs * 1000).round()),
    playing: p.length > 1 && p[1] == '1',
    );
  }

  void _startSlaveTimer() {
    _slaveTimer?.cancel();
    _slaveTimer = Timer.periodic(
        const Duration(milliseconds: 1000), (_) => _slaveTick());
  }

  void _slaveTick() {
    if (!audio.native) return;
    final p = audio.player;
    final isDone = p.processingState == ProcessingState.completed;
    final dur = p.duration;
    final posSecs = (isDone && dur != null)
        ? dur.inMilliseconds / 1000
        : p.position.inMilliseconds / 1000;
    final playing = p.playing || isDone;
    final nearEnd = dur != null &&
        (dur - p.position) <= const Duration(milliseconds: 2500);
    final id = _validId(vid) ? vid! : '';
    playerCtl?.evaluateJavascript(
        source: 'slaveSync($posSecs, $playing, $nearEnd, "$id")');
  }

  void _expectWeb(String id) {
    _expectId = id;
    _expectUntil = DateTime.now().add(const Duration(seconds: 5));
  }

  void _scheduleNextFallback(String forId) {
    _nextFallbackTimer?.cancel();
    _nextFallbackTimer = Timer(const Duration(seconds: 3), () async {
      if (!mounted || !audio.native || audio.stopped || vid != forId) return;
      if (nextVid != null && _validId(nextVid) && nextVid != forId) return;
      final relId = await audio.fetchRelatedNextId(forId);
      if (!mounted || !audio.native || audio.stopped || vid != forId) return;
      if (relId != null && (nextVid == null || nextVid == forId)) {
        nextVid = relId;
        unawaited(audio.queueNext(relId));
      }
    });
  }

  void _onNativeAdvanced(String id) {
    _diag('ROUTE', '_onNativeAdvanced -> $id');
    vid = id;
    nextVid = null;
    failedFor = null;
    _nativeFails = 0;
    audio.clearFocusBlock();
    _expectWeb(id);
    playerCtl?.evaluateJavascript(source: 'mediaCmd("goto", "$id")');
    _scheduleNextFallback(id);
  }

  void _queueUpcoming() {
    final n = nextVid;
    if (audio.native && n != null && _validId(n) && n != vid) {
      unawaited(audio.queueNext(n));
    } else if (audio.native && vid != null) {
      _scheduleNextFallback(vid!);
    }
  }

  Future<void> _advanceNativeImmediately() async {
    _diag('ROUTE',
        '_advanceNativeImmediately() vid=$vid nextVid=$nextVid queuedId=${audio.queuedId}');
    if (!audio.native || audio.stopped || audio.transitioning) return;
    if (await audio.advanceToQueued()) return;
    var target = nextVid;
    if ((target == null || !_validId(target) || target == vid) && vid != null) {
      target = await audio.fetchRelatedNextId(vid!);
    }
    if (target != null &&
        _validId(target) &&
        target != vid &&
        failedFor != target) {
      vid = target;
      nextVid = null;
      failedFor = null;
      _nativeFails = 0;
      audio.clearFocusBlock();
      _expectWeb(target);
      playerCtl?.evaluateJavascript(source: 'mediaCmd("goto", "$target")');
      unawaited(_restartNative(target));
    } else {
      playerCtl?.evaluateJavascript(source: 'mediaCmd("next")');
    }
  }

  Future<void> toNative(int gen) async {
    final id = vid;
    _diag('ROUTE', 'toNative(gen=$gen) start id=$id state=$_routeState');
    if (id == null || _isStale(gen)) return;
    try {
      final s = await _webState();
      if (_isStale(gen)) return;
      final inCallNow = await audio.checkInCall();
      if (_isStale(gen)) return;
      final shouldPlay = s.playing && !audio.isPausedByFocus && !inCallNow;
      final targetPos =
      shouldPlay ? s.pos + const Duration(milliseconds: 200) : s.pos;
      await audio.prepareAndStartNative(id, targetPos, play: shouldPlay);
      if (_isStale(gen)) {
        await audio.endNative();
        return;
      }
      _nativeFails = 0;
      await playerCtl?.evaluateJavascript(source: 'slave(true)');
      if (_isStale(gen)) return;
      _startSlaveTimer();
      _queueUpcoming();
      _diag('ROUTE', 'toNative(gen=$gen) OK id=$id');
    } catch (e, st) {
      _diag('ROUTE', 'toNative(gen=$gen) EȘUAT: $e\n$st');
      if (_isStale(gen) ||
          e is PlayerInterruptedException ||
          audio.transitioning) {
        return;
      }
      await audio.endNative();
      if (++_nativeFails >= 2) {
        failedFor = id;
        _nativeFails = 0;
      } else {
        Future.delayed(const Duration(milliseconds: 800), () {
          if (mounted && vid == id && !_isStale(gen)) syncRoute();
        });
      }
    }
  }

  Future<void> toWeb(int gen) async {
    _diag('ROUTE',
        'toWeb(gen=$gen) start id=$vid pos=${audio.player.position.inMilliseconds}ms state=$_routeState');
    _slaveTimer?.cancel();
    _nextFallbackTimer?.cancel();
    final r = await audio.endNative();
    if (_isStale(gen)) return;

    final inCallNow = await audio.checkInCall();
    if (_isStale(gen)) return;
    final shouldPlay = r.playing && !audio.isPausedByFocus && !inCallNow;
    final targetId = vid;

    final webUrl = await playerCtl?.getUrl();
    if (_isStale(gen)) return;
    final webVid = webUrl?.queryParameters['v'];
    if (_validId(targetId) && webVid != targetId) {
      _diag('ROUTE',
          'reconciliere WebView din background: webVid=$webVid -> targetId=$targetId');
      _expectWeb(targetId!);
      await playerCtl?.evaluateJavascript(source: 'spaGo("/watch?v=$targetId")');
      await Future<void>.delayed(const Duration(milliseconds: 900));
      if (_isStale(gen)) return;
    }

    await playerCtl?.evaluateJavascript(
        source: 'unslave(${r.pos.inMilliseconds / 1000}, $shouldPlay)');
  }

  Future<void> _dropNative() async {
    _nextGen();
    _slaveTimer?.cancel();
    _nextFallbackTimer?.cancel();
    if (audio.native) await audio.endNative();
    _routeState = mode == Mode.off ? RouteState.idle : RouteState.web;
  }

  Future<void> _restartNative(String id) async {
    _diag('ROUTE', '_restartNative() id=$id');
    audio.transitioning = true;
    audio.updateNetLock();
    try {
      await playerCtl?.evaluateJavascript(source: 'slave(true)');
      final inCallNow = await audio.checkInCall();
      await audio.prepareAndStartNative(id, Duration.zero,
          play: !audio.isPausedByFocus && !inCallNow);
      _nativeFails = 0;
      _startSlaveTimer();
      _queueUpcoming();
    } catch (e, st) {
      _diag('ROUTE', '_restartNative() EȘUAT: $e\n$st');
      if (e is PlayerInterruptedException) return;
      failedFor = id;
      _nativeFails = 0;
      _slaveTimer?.cancel();
      await audio.endNative();
      playerCtl?.evaluateJavascript(source: 'unslave(0, true)');
    } finally {
      audio.transitioning = false;
      audio.updateNetLock();
    }
  }

  void setMode(Mode m) {
    _resetGestures();
    setState(() {
      mode = m;
    });
    audio.hasActiveMedia = m != Mode.off;
    playerCtl?.evaluateJavascript(
        source:
        'window.__wantMini = $_isCompactUi; window.applyQuality && applyQuality();');
    pip.invokeMethod('auto', m != Mode.off);
    syncRoute();
  }

  Future<void> onPip(bool on) async {
    _diag('LIFE', 'onPip($on) mode=$mode');
    if (mode == Mode.off) return;

    audio.markTrackActivity();
    if (on) {
      await _exitFullscreen();
      modeBeforePip = mode;
      await playerCtl?.evaluateJavascript(source: 'setMini(true)');
    } else if (modeBeforePip == Mode.full) {
      await playerCtl?.evaluateJavascript(source: 'setMini(false)');
    }
    _resetGestures();
    setState(() {
      inPip = on;
    });
    audio.inPipMode = on;
    audio.inOtherApp = appBg || inPip;
    playerCtl?.evaluateJavascript(
        source:
        'window.__wantMini = $_isCompactUi; window.applyQuality && applyQuality();');
    syncRoute();
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState s) {
    _diag('LIFE',
        'AppLifecycleState -> $s (mode=$mode appBg=$appBg native=${audio.native})');
    final bg = s == AppLifecycleState.paused || s == AppLifecycleState.hidden;
    if (mode != Mode.off) {
      playerCtl?.evaluateJavascript(source: 'window.__bg = $bg');
      if (bg) {
        playerCtl?.resume();
        playerCtl?.resumeTimers();
      } else {
        playerCtl?.resume();
      }
    }

    _bgTimer?.cancel();
    if (bg) {
      audio.inOtherApp = true;
      if (!appBg) {
        _diag('LIFE', 'appBg -> true (imediat) -> syncRoute()');
        appBg = true;
        syncRoute();
      }
    } else if (appBg) {
      _bgTimer = Timer(const Duration(milliseconds: 120), () {
        if (!mounted || !appBg) return;
        _diag('LIFE', 'appBg -> false -> syncRoute()');
        appBg = false;
        audio.inOtherApp = inPip;
        if (!audio.isInCall) {
          audio.clearFocusBlock();
        }
        syncRoute();
      });
    } else {
      audio.inOtherApp = inPip;
    }
  }

  void _schedulePrefetchCurrent(String id) {
    _curPrefetchTimer?.cancel();
    _curPrefetchTimer = Timer(const Duration(seconds: 20), () {
      if (vid == id && mode != Mode.off && !audio.native) {
        unawaited(audio.prefetch(id, warmAudioHead: false));
      }
    });
  }

  void onMedia(Map m) {
    final playing = m['playing'] == true;

    if (playing && audio.isInCall) {
      playerCtl?.evaluateJavascript(source: 'mediaCmd("pause")');
      return;
    }

    if (audio.stopped) {
      if (!playing) return;
      audio.stopped = false;
    }

    final id = (m['id'] as String?) ?? '';
    if (_validId(id)) {
      _playerOnWatch = true;
      audio.hasActiveMedia = true;
    }

    final exp = _expectId;
    if (exp != null) {
      if (id == exp || DateTime.now().isAfter(_expectUntil)) {
        _expectId = null;
      } else {
        return;
      }
    }

    Duration sec(num s) => Duration(milliseconds: (s * 1000).round());
    final pos = sec(m['pos']), dur = sec(m['dur']);

    if (_validId(id) && id != vid) {
      _diag('MEDIA', 'vid schimbat: $vid -> $id (native=${audio.native})');
      vid = id;
      failedFor = null;
      _nativeFails = 0;
      audio.markTrackActivity();
      audio.clearFocusBlock();
      _schedulePrefetchCurrent(id);
      if (_isCompactUi) {
        playerCtl?.evaluateJavascript(source: 'window.__wantMini = true');
      }
      if ((audio.native || appBg) &&
          !audio.transitioning &&
          audio.currentId != id) {
        unawaited(() async {
          if (!await audio.advanceToQueued(only: id)) await _restartNative(id);
        }());
      }
    }

    final upcoming = (m['nextId'] as String?) ?? '';
    if (_validId(upcoming) && upcoming != vid) {
      if (nextVid != upcoming) {
        _diag('MEDIA', 'nextVid detectat din WebView: $upcoming');
      }
      nextVid = upcoming;
      _nextFallbackTimer?.cancel();
      if (audio.native) {
        unawaited(audio.queueNext(upcoming));
      } else if (_prefetchedVid != upcoming &&
          playing &&
          dur > Duration.zero &&
          dur - pos <= const Duration(seconds: 40)) {
        _prefetchedVid = upcoming;
        unawaited(audio.prefetch(upcoming, warmAudioHead: true));
      }
    }

    if (playing && !audio.native && !audio.isRecentlyFocusPaused) {
      audio.clearFocusBlock();
    }

    final title = m['title'] as String;
    final art = m['art'] as String;
    final cur = audio.mediaItem.value;

    final cd = cur?.duration;
    final durDiff = cd == null || (cd - dur).abs() > const Duration(seconds: 2);
    if (cur?.title != title ||
        cur?.id != (vid ?? title) ||
        (!audio.native && durDiff)) {
      audio.mediaItem.add(MediaItem(
        id: vid ?? title,
        title: title,
        artist: m['artist'] as String,
        duration: audio.native ? (cd ?? dur) : dur,
        artUri: art.isEmpty ? null : Uri.parse(art),
      ));
    }

    if (audio.native) return;
    audio.syncWebFocus(playing);
    final st = audio.playbackState.value;
    if (st.playing != playing ||
        (st.position - pos).abs() > const Duration(seconds: 2)) {
      audio.publish(playing, pos);
    }
  }

  Future<void> open(String href) async {
    final url = href.startsWith('http') ? href : 'https://m.youtube.com$href';
    await _dropNative();
    audio.markTrackActivity();
    audio.clearFocusBlock();
    final u = Uri.parse(url);
    vid = u.queryParameters['v'];
    final listId = u.queryParameters['list'];
    unawaited(audio.loadPlaylistContext(listId));
    _diag('MEDIA', 'open() vid=$vid list=$listId');
    if (_playerOnWatch && vid != null) {
      _expectWeb(vid!);
    } else {
      _expectId = null;
    }
    nextVid = null;
    _prefetchedVid = null;
    failedFor = null;
    _nativeFails = 0;
    if (vid != null) _schedulePrefetchCurrent(vid!);
    await playerCtl?.evaluateJavascript(source: 'setMini(false)');
    audio.stopped = false;
    setMode(Mode.full);
    setState(() => ready = false);
    if (_playerOnWatch) {
      final rel = u.hasQuery ? '${u.path}?${u.query}' : u.path;
      playerCtl?.evaluateJavascript(source: 'spaGo(${jsonEncode(rel)})');
    } else {
      playerCtl?.loadUrl(urlRequest: URLRequest(url: WebUri(url)));
    }
    _readyTimer?.cancel();
    _readyTimer = Timer(const Duration(seconds: 6), () {
      if (mounted) setState(() => ready = true);
    });
  }

  Future<void> minimize() async {
    await _exitFullscreen();
    await playerCtl?.evaluateJavascript(source: 'setMini(true)');
    setMode(Mode.mini);
  }

  Future<void> expand() async {
    setMode(Mode.full);
    await playerCtl?.evaluateJavascript(source: 'setMini(false)');
  }

  Future<void> close() async {
    _nextGen();
    await _exitFullscreen();
    _slaveTimer?.cancel();
    _curPrefetchTimer?.cancel();
    _nextFallbackTimer?.cancel();
    await audio.stop();
    audio.hasActiveMedia = false;
    vid = null;
    nextVid = null;
    _prefetchedVid = null;
    _playerOnWatch = false;
    _expectId = null;
    failedFor = null;
    _nativeFails = 0;
    ready = false;
    _routeState = RouteState.idle;
    await playerCtl?.loadUrl(urlRequest: URLRequest(url: WebUri('about:blank')));
    setMode(Mode.off);
  }

  void togglePlayPause() {
    if (audio.native) {
      audio.player.playing ? audio.pause() : audio.play();
    } else {
      final isPlaying = audio.playbackState.value.playing;
      isPlaying ? audio.pause() : audio.play();
    }
  }

  Widget miniBtn(IconData icon, VoidCallback onTap) => Material(
    color: const Color(0xB3303030),
    shape: const CircleBorder(),
    child: InkWell(
      customBorder: const CircleBorder(),
      onTap: onTap,
      child: SizedBox(
        width: 34,
        height: 34,
        child: Icon(icon, color: Colors.white, size: 20),
      ),
    ),
  );

  Widget playerBox(double screenW, double screenH) {
    final mini = mode == Mode.mini && !inPip;
    final lift = (mode == Mode.full && !inPip) ? barH : 0.0;
    final isLeftCorner =
        miniCorner == MiniCorner.topLeft || miniCorner == MiniCorner.bottomLeft;

    return ClipRRect(
      borderRadius: BorderRadius.circular(mini ? 8 : 0),
      child: Stack(children: [
        _playerWeb,
        if (mode != Mode.off && !ready && vid != null)
          Container(
            color: Colors.black,
            alignment: Alignment.topCenter,
            padding: EdgeInsets.only(top: lift),
            child: AspectRatio(
              aspectRatio: 16 / 9,
              child: Image.network(
                'https://i.ytimg.com/vi/$vid/mqdefault.jpg',
                fit: BoxFit.cover,
                errorBuilder: (_, __, ___) =>
                const ColoredBox(color: Colors.black),
              ),
            ),
          ),
        if (mini) ...[
          GestureDetector(
            onTap: expand,
            behavior: HitTestBehavior.opaque,
            onScaleStart: (d) => _onMiniScaleStart(d, screenW, screenH),
            onScaleUpdate: (d) => _onMiniScaleUpdate(d, screenW, screenH),
            onScaleEnd: (d) => _onMiniScaleEnd(d, screenW, screenH),
            child: Container(color: Colors.transparent),
          ),
          Positioned(
            top: 8,
            left: 8,
            child: StreamBuilder<PlaybackState>(
              stream: audio.playbackState,
              builder: (context, snapshot) {
                final playing = snapshot.data?.playing ?? false;
                return miniBtn(
                  playing ? Icons.pause : Icons.play_arrow,
                  togglePlayPause,
                );
              },
            ),
          ),
          Positioned(
            top: 8,
            right: 8,
            child: miniBtn(Icons.close, close),
          ),
          Positioned(
            bottom: 0,
            left: isLeftCorner ? null : 0,
            right: isLeftCorner ? 0 : null,
            child: GestureDetector(
              behavior: HitTestBehavior.opaque,
              onPanStart: (_) => _onGripStart(screenW, screenH),
              onPanUpdate: (d) =>
                  _onGripUpdate(d, isLeftCorner, screenW, screenH),
              onPanEnd: (_) => _onGripEnd(),
              onPanCancel: _onGripEnd,
              child: SizedBox(
                width: 32,
                height: 32,
                child: CustomPaint(
                  painter: _ResizeGripPainter(isRightSide: isLeftCorner),
                ),
              ),
            ),
          ),
        ],
      ]),
    );
  }

  @override
  Widget build(BuildContext context) {
    return PopScope(
      canPop: false,
      onPopInvokedWithResult: (didPop, result) async {
        if (isFullscreen) {
          await playerCtl?.evaluateJavascript(
            source: 'if (document.fullscreenElement) document.exitFullscreen();',
          );
          await _exitFullscreen();
        } else if (mode == Mode.full) {
          minimize();
        } else if (await mainCtl?.canGoBack() ?? false) {
          mainCtl!.goBack();
        } else {
          SystemNavigator.pop();
        }
      },
      child: Scaffold(
        body: SafeArea(
          child: LayoutBuilder(builder: (context, bc) {
            final w = bc.maxWidth, h = bc.maxHeight;

            final rect = inPip
                ? Rect.fromLTWH(0, 0, w, h)
                : switch (mode) {
              Mode.full => Rect.fromLTWH(0, -barH, w, h + barH),
              Mode.mini => _committedRect(w, h),
              Mode.off => Rect.fromLTWH(0, 0, w, h),
            };

            return Stack(children: [
              _mainWeb,
              Positioned.fromRect(
                rect: rect,
                child: ValueListenableBuilder<Offset>(
                  valueListenable: _dragOffset,
                  builder: (_, offset, child) =>
                      Transform.translate(offset: offset, child: child),
                  child: Offstage(
                    offstage: mode == Mode.off,
                    child: playerBox(w, h),
                  ),
                ),
              ),
              ValueListenableBuilder<Rect?>(
                valueListenable: _resizePreview,
                builder: (_, previewRect, __) {
                  if (mode != Mode.mini || inPip || previewRect == null) {
                    return const SizedBox.shrink();
                  }
                  return Positioned.fromRect(
                    rect: previewRect,
                    child: IgnorePointer(
                      child: DecoratedBox(
                        decoration: BoxDecoration(
                          border: Border.all(color: Colors.white70, width: 2),
                          borderRadius: BorderRadius.circular(8),
                          color: const Color(0x33000000),
                        ),
                      ),
                    ),
                  );
                },
              ),
              if (mode == Mode.full && !inPip && !isFullscreen && ready)
                Positioned(
                  top: w * 9 / 16 + 4,
                  right: 8,
                  child: _qualityBtn(),
                ),
            ]);
          }),
        ),
      ),
    );
  }
}

class _ResizeGripPainter extends CustomPainter {
  final bool isRightSide;
  const _ResizeGripPainter({required this.isRightSide});

  @override
  void paint(Canvas canvas, Size size) {
    final paint = Paint()
      ..color = Colors.white70
      ..strokeWidth = 2.2
      ..strokeCap = StrokeCap.round
      ..style = PaintingStyle.stroke;

    const pad = 6.0;
    const len = 10.0;
    final path = Path();
    if (isRightSide) {
      path.moveTo(size.width - pad - len, size.height - pad);
      path.lineTo(size.width - pad, size.height - pad);
      path.lineTo(size.width - pad, size.height - pad - len);
    } else {
      path.moveTo(pad + len, size.height - pad);
      path.lineTo(pad, size.height - pad);
      path.lineTo(pad, size.height - pad - len);
    }
    canvas.drawPath(path, paint);
  }

  @override
  bool shouldRepaint(_ResizeGripPainter oldDelegate) =>
      oldDelegate.isRightSide != isRightSide;
}