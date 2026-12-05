import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:app_settings/app_settings.dart';
import 'package:audioplayers/audioplayers.dart';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:image_picker/image_picker.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:web_socket_channel/web_socket_channel.dart';
import 'package:wifi_scan/wifi_scan.dart';

// ───────────────────────── TEMALAR ─────────────────────────
class Pal {
  final String name;
  final Brightness brightness;
  final Color bg, card, card2, accent, ok, bad, text;
  const Pal(this.name, this.brightness, this.bg, this.card, this.card2, this.accent, this.ok, this.bad, this.text);
}

const palettes = <Pal>[
  Pal('Aslan Altın', Brightness.dark, Color(0xFF070A12), Color(0xFF111827), Color(0xFF1E293B), Color(0xFFFBBF24), Color(0xFF22C55E), Color(0xFFEF4444), Color(0xFFFFFFFF)),
  Pal('Gece Mavisi', Brightness.dark, Color(0xFF050B18), Color(0xFF0B1730), Color(0xFF14264A), Color(0xFF38BDF8), Color(0xFF22C55E), Color(0xFFEF4444), Color(0xFFFFFFFF)),
  Pal('AMOLED Kırmızı', Brightness.dark, Color(0xFF000000), Color(0xFF0E0E0E), Color(0xFF1C1C1C), Color(0xFFEF4444), Color(0xFF22C55E), Color(0xFFF97316), Color(0xFFFFFFFF)),
  Pal('Açık Tema', Brightness.light, Color(0xFFF3F4F6), Color(0xFFFFFFFF), Color(0xFFE5E7EB), Color(0xFFB45309), Color(0xFF16A34A), Color(0xFFDC2626), Color(0xFF111827)),
];

class C {
  static Pal p = palettes[0];
  static Color get bg => p.bg;
  static Color get card => p.card;
  static Color get card2 => p.card2;
  static Color get accent => p.accent;
  static Color get ok => p.ok;
  static Color get bad => p.bad;
  static Color get text => p.text;
  static Color get sub => p.text.withValues(alpha: 0.70);
  static Color get dim => p.text.withValues(alpha: 0.40);
  static Color get line => p.text.withValues(alpha: 0.12);
  static Color get okBorder => Color.lerp(p.ok, Colors.white, 0.4)!;
}

final themeNotifier = ValueNotifier<int>(0);

Future<void> setTheme(int i) async {
  C.p = palettes[i];
  themeNotifier.value = i;
  final sp = await SharedPreferences.getInstance();
  await sp.setInt('theme', i);
}

TextStyle ts(double size, {FontWeight w = FontWeight.w900, Color? c}) =>
    TextStyle(fontSize: size, fontWeight: w, color: c);

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  SystemChrome.setPreferredOrientations([DeviceOrientation.portraitUp]);
  final sp = await SharedPreferences.getInstance();
  final raw = sp.getInt('theme') ?? 0;
  final t = (raw >= 0 && raw < palettes.length) ? raw : 0;
  C.p = palettes[t];
  themeNotifier.value = t;
  runApp(const CimEnerjiApp());
}

class CimEnerjiApp extends StatelessWidget {
  const CimEnerjiApp({super.key});
  @override
  Widget build(BuildContext context) => ValueListenableBuilder<int>(
        valueListenable: themeNotifier,
        builder: (_, __, ___) {
          final dark = C.p.brightness == Brightness.dark;
          SystemChrome.setSystemUIOverlayStyle(SystemUiOverlayStyle(
            statusBarColor: Colors.transparent,
            statusBarIconBrightness: dark ? Brightness.light : Brightness.dark,
            systemNavigationBarColor: C.card,
            systemNavigationBarIconBrightness: dark ? Brightness.light : Brightness.dark,
          ));
          return MaterialApp(
            debugShowCheckedModeBanner: false,
            title: 'CİM ENERJİ - Aslan',
            theme: ThemeData(
              useMaterial3: true,
              brightness: C.p.brightness,
              scaffoldBackgroundColor: C.bg,
              colorScheme: ColorScheme.fromSeed(seedColor: C.accent, brightness: C.p.brightness)
                  .copyWith(primary: C.accent, surface: C.card),
            ),
            home: const HomeScreen(),
          );
        },
      );
}

// ───────────────────── ROBOT BAĞLANTISI ─────────────────────
/// WebSocket, telemetri, ping, watchdog ve komut günlüğü tek yerde.
/// Telemetri YALNIZCA ESP32'den gelen veriyle dolar.
class RobotLink extends ChangeNotifier {
  WebSocketChannel? _ch;
  StreamSubscription? _sub;
  Timer? _tick;
  DateTime? _lastData;
  String _lastSent = '';
  DateTime _lastSentAt = DateTime.fromMillisecondsSinceEpoch(0);
  String _lastRaw = '';

  String address = '192.168.4.1:81';
  bool connected = false;
  bool connecting = false;
  String status = 'Bağlı değil — robotun Wi-Fi ağına bağlanın';
  int uptime = 0;
  final List<String> log = [];

  int? battery;
  bool esp = false, btsLeft = false, btsRight = false, brush = false;
  bool frontAlarm = false, rearAlarm = false;
  String mode = 'DUR';
  String speed = '';

  bool get alarm => frontAlarm || rearAlarm;

  String _two(int n) => n.toString().padLeft(2, '0');

  void _log(String s) {
    final t = DateTime.now();
    log.add('${_two(t.hour)}:${_two(t.minute)}:${_two(t.second)}  $s');
    if (log.length > 200) log.removeAt(0);
  }

  void clearLog() {
    log.clear();
    notifyListeners();
  }

  Future<void> connect(String addr) async {
    if (connecting) return;
    address = addr.trim();
    await _close();
    connecting = true;
    status = 'ws://$address bağlanılıyor...';
    _log('• ws://$address bağlanılıyor');
    notifyListeners();

    try {
      final ch = WebSocketChannel.connect(Uri.parse('ws://$address'));
      await ch.ready.timeout(const Duration(seconds: 4));
      _ch = ch;
      connected = true;
      esp = true;
      uptime = 0;
      _lastData = DateTime.now();
      status = 'Bağlandı — canlı veri bekleniyor';
      _log('• Bağlandı');
      _sub = ch.stream.listen(
        _onData,
        onDone: () => _reset('Bağlantı kesildi'),
        onError: (_) => _reset('İletişim hatası'),
      );
      _tick = Timer.periodic(const Duration(seconds: 1), (_) => _onTick());
      ch.sink.add('DURUM_SOR');
      _log('➔ DURUM_SOR');
    } catch (_) {
      await _close();
      _reset('Robot yanıt vermedi. Telefonun Wi-Fi ayarından robot ağına bağlanın.');
    }
    connecting = false;
    notifyListeners();
  }

  void _onTick() {
    if (!connected) return;
    if (_lastData != null && DateTime.now().difference(_lastData!).inSeconds > 5) {
      _reset('Veri akışı kesildi (zaman aşımı)');
      return;
    }
    uptime++;
    if (uptime % 2 == 0) _ch?.sink.add('PING');
    notifyListeners();
  }

  void _onData(dynamic data) {
    _lastData = DateTime.now();
    final raw = data.toString();
    if (raw != _lastRaw) {
      _lastRaw = raw;
      _log('⬅ ${raw.length > 140 ? raw.substring(0, 140) : raw}');
    }
    try {
      final d = jsonDecode(raw) as Map<String, dynamic>;
      if (d['pil'] is num) battery = (d['pil'] as num).toInt();
      if (d.containsKey('esp')) esp = d['esp'] == true;
      if (d.containsKey('bts_sol')) btsLeft = d['bts_sol'] == true;
      if (d.containsKey('bts_sag')) btsRight = d['bts_sag'] == true;
      if (d.containsKey('firca_su')) brush = d['firca_su'] == true;
      if (d.containsKey('on_lazer')) frontAlarm = d['on_lazer'] == true;
      if (d.containsKey('arka_lazer')) rearAlarm = d['arka_lazer'] == true;
      if (d.containsKey('mod')) mode = d['mod'].toString();
      if (d.containsKey('hiz')) speed = d['hiz'].toString();
      status = 'Canlı veri akışı aktif';
    } catch (_) {
      status = 'ESP32: $raw';
    }
    notifyListeners();
  }

  /// Komutu ESP32'ye gönderir. Bağlantı yoksa false döner.
  /// [logAs] günlükte gösterilecek metin (şifre gizlemek için).
  bool send(String cmd, {String? logAs}) {
    if (!connected || _ch == null) return false;
    try {
      _ch!.sink.add(cmd);
      final now = DateTime.now();
      final repeat = cmd == _lastSent && now.difference(_lastSentAt).inMilliseconds < 1000;
      _lastSent = cmd;
      _lastSentAt = now;
      if (cmd != 'PING' && !repeat) {
        _log('➔ ${logAs ?? cmd}');
        status = 'Emir gönderildi ➔ ${logAs ?? cmd}';
        notifyListeners();
      }
      return true;
    } catch (_) {
      _reset('Komut gönderilirken bağlantı koptu');
      return false;
    }
  }

  /// ESP32'ye ev/ofis Wi-Fi bilgisini yollar (ESP32 yazılımı desteklemeli).
  bool sendWifiConfig(String ssid, String pass) =>
      send(jsonEncode({'cmd': 'WIFI', 'ssid': ssid, 'pass': pass}), logAs: 'WIFI_AYAR ($ssid)');

  Future<void> _close() async {
    _tick?.cancel();
    await _sub?.cancel();
    _sub = null;
    try {
      await _ch?.sink.close();
    } catch (_) {}
    _ch = null;
  }

  void _reset(String reason) {
    _close();
    if (connected) _log('• $reason');
    connected = false;
    battery = null;
    esp = btsLeft = btsRight = brush = false;
    frontAlarm = rearAlarm = false;
    mode = 'DUR';
    speed = '';
    status = reason;
    notifyListeners();
  }

  Future<void> disconnect() async {
    send('DUR');
    _reset('Bağlantı kapatıldı');
  }

  @override
  void dispose() {
    _close();
    super.dispose();
  }
}

// ───────────────────────── ANA EKRAN ─────────────────────────
class HomeScreen extends StatefulWidget {
  const HomeScreen({super.key});
  @override
  State<HomeScreen> createState() => _HomeScreenState();
}

class _HomeScreenState extends State<HomeScreen> {
  final link = RobotLink();
  final player = AudioPlayer();
  Timer? _alarmLoop;
  bool _wasAlarm = false;
  int _tab = 0;
  File? _logo;

  @override
  void initState() {
    super.initState();
    link.addListener(_onLink);
    themeNotifier.addListener(_onTheme);
    _loadPrefs();
  }

  @override
  void dispose() {
    link.removeListener(_onLink);
    themeNotifier.removeListener(_onTheme);
    link.dispose();
    _alarmLoop?.cancel();
    player.dispose();
    super.dispose();
  }

  void _onTheme() {
    if (mounted) setState(() {});
  }

  Future<void> _loadPrefs() async {
    final p = await SharedPreferences.getInstance();
    final path = p.getString('logo');
    final addr = p.getString('addr');
    if (addr != null) link.address = addr;
    if (path != null && File(path).existsSync() && mounted) {
      setState(() => _logo = File(path));
    }
  }

  Future<void> _pickLogo() async {
    final x = await ImagePicker().pickImage(source: ImageSource.gallery, maxWidth: 400);
    if (x == null) return;
    final p = await SharedPreferences.getInstance();
    await p.setString('logo', x.path);
    if (mounted) setState(() => _logo = File(x.path));
  }

  void _onLink() {
    if (!mounted) return;
    setState(() {});
    final a = link.alarm;
    if (a && !_wasAlarm) {
      _beep();
      _alarmLoop?.cancel();
      _alarmLoop = Timer.periodic(const Duration(milliseconds: 1400), (_) {
        link.alarm ? _beep() : _alarmLoop?.cancel();
      });
    } else if (!a && _wasAlarm) {
      _alarmLoop?.cancel();
      player.stop();
    }
    _wasAlarm = a;
  }

  Future<void> _beep() async {
    HapticFeedback.heavyImpact();
    try {
      await player.stop();
      await player.play(AssetSource('tuu_alarm.wav'));
    } catch (_) {
      SystemSound.play(SystemSoundType.alert);
    }
  }

  void _cmd(String c) {
    if (!link.send(c)) {
      HapticFeedback.vibrate();
      ScaffoldMessenger.of(context)
        ..hideCurrentSnackBar()
        ..showSnackBar(SnackBar(
          backgroundColor: const Color(0xFF991B1B),
          duration: const Duration(seconds: 2),
          content: const Text('Robot bağlı değil — komut gönderilmedi'),
        ));
    }
  }

  void _toggleDrive(String m) => _cmd(link.mode == m ? 'DUR' : m);

  void _openSettings() {
    Navigator.of(context).push(MaterialPageRoute(builder: (_) => SettingsScreen(link: link)));
  }

  void _openConnect() {
    final ctrl = TextEditingController(text: link.address);
    showModalBottomSheet(
      context: context,
      isScrollControlled: true,
      backgroundColor: C.card,
      shape: const RoundedRectangleBorder(borderRadius: BorderRadius.vertical(top: Radius.circular(20))),
      builder: (ctx) => Padding(
        padding: EdgeInsets.fromLTRB(20, 20, 20, MediaQuery.of(ctx).viewInsets.bottom + 20),
        child: Column(
          mainAxisSize: MainAxisSize.min,
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text('Robota Bağlan', style: ts(18)),
            const SizedBox(height: 12),
            _step('1', 'Telefonun Wi-Fi ayarından robotun ağına bağlanın.'),
            _step('2', 'Adresi kontrol edip "Bağlan"a basın.'),
            const SizedBox(height: 4),
            TextButton.icon(
              onPressed: () => AppSettings.openAppSettings(type: AppSettingsType.wifi),
              icon: const Icon(Icons.wifi_find, size: 18),
              label: const Text('Telefon Wi-Fi ayarlarını aç'),
            ),
            const SizedBox(height: 4),
            TextField(
              controller: ctrl,
              keyboardType: TextInputType.url,
              decoration: const InputDecoration(
                labelText: 'ESP32 adresi (IP:port)',
                prefixText: 'ws://',
                border: OutlineInputBorder(),
              ),
            ),
            const SizedBox(height: 14),
            SizedBox(
              width: double.infinity,
              height: 48,
              child: FilledButton.icon(
                style: FilledButton.styleFrom(backgroundColor: C.ok, foregroundColor: Colors.white),
                icon: const Icon(Icons.link),
                label: const Text('Bağlan', style: TextStyle(fontWeight: FontWeight.w900)),
                onPressed: () async {
                  Navigator.pop(ctx);
                  final p = await SharedPreferences.getInstance();
                  await p.setString('addr', ctrl.text.trim());
                  link.connect(ctrl.text);
                },
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _step(String n, String t) => Padding(
        padding: const EdgeInsets.only(bottom: 6),
        child: Row(children: [
          CircleAvatar(radius: 10, backgroundColor: C.accent, child: Text(n, style: const TextStyle(color: Colors.black, fontSize: 11, fontWeight: FontWeight.w900))),
          const SizedBox(width: 10),
          Expanded(child: Text(t, style: ts(13, w: FontWeight.normal, c: C.sub))),
        ]),
      );

  // ── Build
  @override
  Widget build(BuildContext context) {
    return Scaffold(
      bottomNavigationBar: NavigationBar(
        backgroundColor: C.card,
        indicatorColor: C.accent.withValues(alpha: 0.25),
        selectedIndex: _tab,
        height: 62,
        onDestinationSelected: (i) => setState(() => _tab = i),
        destinations: const [
          NavigationDestination(icon: Icon(Icons.dashboard_rounded), label: 'Durum'),
          NavigationDestination(icon: Icon(Icons.gamepad_rounded), label: 'Kontrol'),
          NavigationDestination(icon: Icon(Icons.receipt_long_rounded), label: 'Günlük'),
        ],
      ),
      body: SafeArea(
        child: Padding(
          padding: const EdgeInsets.fromLTRB(12, 8, 12, 8),
          child: Column(children: [
            _header(),
            const SizedBox(height: 10),
            _telemetry(),
            const SizedBox(height: 10),
            Expanded(child: _tab == 0 ? _statusTab() : (_tab == 1 ? _controlTab() : _logTab())),
            const SizedBox(height: 8),
            _statusBar(),
          ]),
        ),
      ),
    );
  }

  Widget _header() {
    return _Card(
      borderColor: C.accent.withValues(alpha: 0.35),
      child: Column(children: [
        Row(children: [
          const SizedBox(width: 40),
          Expanded(
            child: Row(mainAxisAlignment: MainAxisAlignment.center, children: [
              Text('CİM ENERJİ', style: ts(20).copyWith(letterSpacing: 1)),
              const SizedBox(width: 10),
              GestureDetector(
                onTap: _pickLogo,
                child: Container(
                  width: 46,
                  height: 46,
                  decoration: BoxDecoration(shape: BoxShape.circle, border: Border.all(color: C.accent, width: 2)),
                  child: ClipOval(
                    child: _logo != null
                        ? Image.file(_logo!, fit: BoxFit.cover)
                        : CustomPaint(painter: LionPainter()),
                  ),
                ),
              ),
              const SizedBox(width: 8),
              Text('"Aslan"', style: ts(16, c: C.accent)),
            ]),
          ),
          SizedBox(
            width: 40,
            child: IconButton(
              padding: EdgeInsets.zero,
              icon: Icon(Icons.settings_rounded, color: C.sub),
              onPressed: _openSettings,
            ),
          ),
        ]),
        const SizedBox(height: 10),
        SizedBox(
          width: double.infinity,
          child: Material(
            color: link.connected ? C.ok : C.card2,
            borderRadius: BorderRadius.circular(10),
            child: InkWell(
              borderRadius: BorderRadius.circular(10),
              onTap: link.connecting ? null : (link.connected ? link.disconnect : _openConnect),
              child: Container(
                padding: const EdgeInsets.symmetric(vertical: 11),
                decoration: BoxDecoration(
                  borderRadius: BorderRadius.circular(10),
                  border: Border.all(color: link.connected ? C.okBorder : C.accent, width: 1.4),
                ),
                child: Row(mainAxisAlignment: MainAxisAlignment.center, children: [
                  Icon(link.connecting ? Icons.hourglass_top : Icons.wifi, size: 18, color: link.connected ? Colors.white : C.text),
                  const SizedBox(width: 6),
                  Text(
                    link.connected ? 'Bağlı — kapatmak için dokun' : (link.connecting ? 'Bağlanıyor...' : 'Bağlan'),
                    style: ts(14, c: link.connected ? Colors.white : C.text),
                  ),
                ]),
              ),
            ),
          ),
        ),
      ]),
    );
  }

  Widget _telemetry() {
    final b = link.battery;
    final t = link.uptime;
    final bc = b == null ? C.dim : (b < 20 ? C.bad : (b < 50 ? C.accent : C.ok));
    return Row(children: [
      Expanded(child: _tile('Pil Seviyesi', b == null ? '-- %' : '%$b', Icons.battery_charging_full, bc)),
      const SizedBox(width: 10),
      Expanded(
        child: _tile(
          'Çalışma Süresi',
          '${(t ~/ 60).toString().padLeft(2, '0')}:${(t % 60).toString().padLeft(2, '0')}',
          Icons.timer_outlined,
          link.connected ? C.ok : C.dim,
        ),
      ),
    ]);
  }

  Widget _tile(String title, String value, IconData icon, Color color) => _Card(
        padding: const EdgeInsets.symmetric(vertical: 10, horizontal: 12),
        child: Row(children: [
          Icon(icon, color: color, size: 26),
          const SizedBox(width: 8),
          Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
            Text(title, style: ts(11, w: FontWeight.bold, c: C.sub)),
            Text(value, style: ts(18)),
          ]),
        ]),
      );

  Widget _statusBar() => Container(
        width: double.infinity,
        padding: const EdgeInsets.symmetric(vertical: 7, horizontal: 10),
        decoration: BoxDecoration(
          color: C.card,
          borderRadius: BorderRadius.circular(8),
          border: Border.all(color: (link.connected ? C.ok : C.bad).withValues(alpha: 0.5)),
        ),
        child: Text(
          link.status,
          maxLines: 2,
          overflow: TextOverflow.ellipsis,
          style: ts(11, w: FontWeight.w600, c: link.connected ? C.ok : C.bad),
        ),
      );

  /// İçerik küçük ekrana sığmazsa kaydırılır, sığarsa eşit aralıklı dağılır.
  Widget _scrollBody(List<Widget> kids) {
    final spaced = <Widget>[];
    for (var i = 0; i < kids.length; i++) {
      if (i > 0) spaced.add(const SizedBox(height: 8));
      spaced.add(kids[i]);
    }
    return LayoutBuilder(
      builder: (ctx, cons) => SingleChildScrollView(
        child: ConstrainedBox(
          constraints: BoxConstraints(minHeight: cons.maxHeight),
          child: Column(mainAxisAlignment: MainAxisAlignment.spaceBetween, children: spaced),
        ),
      ),
    );
  }

  // ── Durum sekmesi
  Widget _statusTab() {
    return _scrollBody([
      _Card(
        padding: const EdgeInsets.all(14),
        child: Column(children: [
          Row(mainAxisAlignment: MainAxisAlignment.spaceBetween, children: [
            Text('Robot Anlık Durum', style: ts(15, c: C.accent)),
            Text(link.connected ? 'WI-FI CANLI' : 'BAĞLI DEĞİL', style: ts(10, c: link.connected ? C.ok : C.bad)),
          ]),
          Divider(color: C.line, height: 16),
          _row('ESP32', link.esp),
          const SizedBox(height: 8),
          _row('BTS Sol Motor', link.btsLeft),
          const SizedBox(height: 8),
          _row('BTS Sağ Motor', link.btsRight),
          const SizedBox(height: 8),
          _row('Fırça ve Su', link.brush),
        ]),
      ),
      Row(children: [
        Expanded(
          child: _action(
            link.brush ? 'Fırça ve Su\n(Çalışıyor)' : 'Fırça ve Su\nÇalıştır',
            link.brush,
            () => _cmd('FIRCA_SU_BASLAT'),
          ),
        ),
        const SizedBox(width: 10),
        Expanded(child: _action('Fırça ve Su\nDurdur', false, () => _cmd('FIRCA_SU_DURDUR'), danger: true)),
      ]),
      _Card(
        borderColor: link.alarm ? C.bad : C.line,
        borderWidth: link.alarm ? 2 : 1,
        child: Row(children: [
          Expanded(child: _laser('Ön Lazer', link.frontAlarm)),
          const SizedBox(width: 10),
          Expanded(child: _laser('Arka Lazer', link.rearAlarm)),
        ]),
      ),
    ]);
  }

  Widget _row(String name, bool on) => Row(mainAxisAlignment: MainAxisAlignment.spaceBetween, children: [
        Text('$name  ➔', style: ts(14, w: FontWeight.bold)),
        Container(
          padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 4),
          decoration: BoxDecoration(
            color: on ? C.ok.withValues(alpha: 0.22) : C.line,
            borderRadius: BorderRadius.circular(8),
            border: Border.all(color: on ? C.ok : C.line),
          ),
          child: Text(on ? 'Çalışıyor' : 'Çalışmıyor', style: ts(12, c: on ? C.ok : C.dim)),
        ),
      ]);

  Widget _laser(String title, bool alarm) => AnimatedContainer(
        duration: const Duration(milliseconds: 120),
        padding: const EdgeInsets.symmetric(vertical: 14),
        decoration: BoxDecoration(
          color: alarm ? const Color(0xFFDC2626) : C.card2,
          borderRadius: BorderRadius.circular(10),
          border: Border.all(color: alarm ? Colors.redAccent.shade100 : C.line, width: alarm ? 2.5 : 1),
        ),
        child: Column(children: [
          Text(title, style: ts(15, c: alarm ? Colors.white : C.text)),
          const SizedBox(height: 3),
          Text(
            !link.connected ? 'Bağlantı bekleniyor' : (alarm ? 'ALGILADI! (TÜÜ TÜÜ TÜÜ)' : 'Normal'),
            style: ts(10, w: FontWeight.bold, c: !link.connected ? C.dim : (alarm ? Colors.yellowAccent : C.ok)),
          ),
        ]),
      );

  Widget _action(String text, bool active, VoidCallback onTap, {bool danger = false}) => FilledButton(
        style: FilledButton.styleFrom(
          backgroundColor: active ? C.ok : C.card2,
          foregroundColor: active ? Colors.white : (link.connected ? C.text : C.dim),
          padding: const EdgeInsets.symmetric(vertical: 18),
          side: BorderSide(color: active ? C.okBorder : (danger ? C.bad.withValues(alpha: 0.5) : C.line), width: 1.4),
          shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(12)),
        ),
        onPressed: onTap,
        child: Text(text, textAlign: TextAlign.center, style: const TextStyle(fontWeight: FontWeight.w900, fontSize: 13)),
      );

  // ── Kontrol sekmesi
  Widget _controlTab() {
    final auto = link.mode == 'OTONOM';
    final fw = link.mode == 'ORTAK_ILERI';
    final bw = link.mode == 'ORTAK_GERI';
    return _scrollBody([
      Row(children: [
        Expanded(
          child: FilledButton(
            style: FilledButton.styleFrom(
              backgroundColor: const Color(0xFFDC2626),
              padding: const EdgeInsets.symmetric(vertical: 16),
              shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(12)),
            ),
            onPressed: () => _cmd('STOP'),
            child: const Text('STOP', style: TextStyle(fontSize: 18, fontWeight: FontWeight.w900, color: Colors.white)),
          ),
        ),
        const SizedBox(width: 12),
        Expanded(child: _action(auto ? 'Devam (Aktif)' : 'Devam', auto, () => _cmd('DEVAM_BASLAT'))),
      ]),
      Row(children: [
        Expanded(child: _motorCard('Sol Motor', 'SOL')),
        const SizedBox(width: 10),
        Expanded(child: _motorCard('Sağ Motor', 'SAG')),
      ]),
      _Card(
        padding: const EdgeInsets.fromLTRB(16, 10, 16, 12),
        child: Column(children: [
          Text('Ortak Buton', style: ts(13, c: C.sub)),
          const SizedBox(height: 8),
          Row(children: [
            Expanded(child: _toggle('İleri', Icons.keyboard_arrow_up_rounded, fw, () => _toggleDrive('ORTAK_ILERI'))),
            const SizedBox(width: 10),
            Expanded(child: _toggle('Geri', Icons.keyboard_arrow_down_rounded, bw, () => _toggleDrive('ORTAK_GERI'))),
          ]),
        ]),
      ),
      Row(children: [
        Expanded(child: _speed('Hız Max', 'MAX')),
        const SizedBox(width: 8),
        Expanded(child: _speed('Hız Orta', 'ORTA')),
        const SizedBox(width: 8),
        Expanded(child: _speed('Hız Düşük', 'DUSUK')),
      ]),
    ]);
  }

  Widget _motorCard(String title, String prefix) => _Card(
        padding: const EdgeInsets.all(8),
        child: Column(children: [
          Text(title, style: ts(13, c: C.accent)),
          const SizedBox(height: 4),
          Text('basılı tut', style: ts(9, w: FontWeight.normal, c: C.dim)),
          const SizedBox(height: 6),
          Row(children: [
            Expanded(
              child: HoldButton(
                label: 'İleri',
                icon: Icons.arrow_drop_up_rounded,
                active: link.mode == '${prefix}_ILERI',
                enabled: link.connected,
                onHold: () => link.send('${prefix}_ILERI'),
                onRelease: () => link.send('DUR'),
              ),
            ),
            const SizedBox(width: 6),
            Expanded(
              child: HoldButton(
                label: 'Geri',
                icon: Icons.arrow_drop_down_rounded,
                active: link.mode == '${prefix}_GERI',
                enabled: link.connected,
                onHold: () => link.send('${prefix}_GERI'),
                onRelease: () => link.send('DUR'),
              ),
            ),
          ]),
        ]),
      );

  Widget _toggle(String label, IconData icon, bool active, VoidCallback onTap) => FilledButton(
        style: FilledButton.styleFrom(
          backgroundColor: active ? C.ok : C.card2,
          foregroundColor: active ? Colors.white : (link.connected ? C.text : C.dim),
          padding: const EdgeInsets.symmetric(vertical: 10),
          side: BorderSide(color: active ? C.okBorder : C.line),
          shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(12)),
        ),
        onPressed: onTap,
        child: Column(children: [
          Icon(icon, size: 26),
          Text(active ? '$label (Aktif)' : label, style: const TextStyle(fontWeight: FontWeight.w900, fontSize: 14)),
        ]),
      );

  Widget _speed(String label, String code) {
    final on = link.connected && link.speed == code;
    return FilledButton(
      style: FilledButton.styleFrom(
        backgroundColor: on ? C.ok : C.card2,
        foregroundColor: on ? Colors.white : (link.connected ? C.text : C.dim),
        padding: const EdgeInsets.symmetric(vertical: 14),
        side: BorderSide(color: on ? C.okBorder : C.line),
        shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(12)),
      ),
      onPressed: () => _cmd('HIZ_$code'),
      child: Text(label, style: const TextStyle(fontWeight: FontWeight.w900, fontSize: 12)),
    );
  }

  // ── Günlük sekmesi: giden (➔) ve gelen (⬅) tüm mesajlar
  Widget _logTab() {
    final items = link.log.reversed.toList();
    return _Card(
      padding: const EdgeInsets.fromLTRB(12, 6, 6, 8),
      child: Column(children: [
        Row(children: [
          Text('Komut Günlüğü', style: ts(14, c: C.accent)),
          const Spacer(),
          Text('${items.length} kayıt', style: ts(11, w: FontWeight.bold, c: C.sub)),
          IconButton(
            icon: Icon(Icons.delete_outline, color: C.sub),
            onPressed: link.clearLog,
          ),
        ]),
        Divider(color: C.line, height: 4),
        Expanded(
          child: items.isEmpty
              ? Center(child: Text('Henüz komut yok', style: TextStyle(color: C.dim)))
              : ListView.builder(
                  itemCount: items.length,
                  itemBuilder: (_, i) {
                    final s = items[i];
                    final sent = s.contains('➔');
                    final recv = s.contains('⬅');
                    return Padding(
                      padding: const EdgeInsets.symmetric(vertical: 2),
                      child: Text(
                        s,
                        style: TextStyle(
                          fontFamily: 'monospace',
                          fontSize: 11,
                          color: sent ? C.accent : (recv ? C.ok : C.sub),
                        ),
                      ),
                    );
                  },
                ),
        ),
      ]),
    );
  }
}

// ───────────────────────── AYARLAR ─────────────────────────
class SettingsScreen extends StatefulWidget {
  final RobotLink link;
  const SettingsScreen({super.key, required this.link});
  @override
  State<SettingsScreen> createState() => _SettingsScreenState();
}

class _SettingsScreenState extends State<SettingsScreen> {
  late final TextEditingController addr = TextEditingController(text: widget.link.address);
  final ssid = TextEditingController();
  final pass = TextEditingController();
  List<WiFiAccessPoint> nets = [];
  bool scanning = false;
  String scanMsg = 'Henüz taranmadı';

  @override
  void initState() {
    super.initState();
    themeNotifier.addListener(_refresh);
    widget.link.addListener(_refresh);
  }

  @override
  void dispose() {
    themeNotifier.removeListener(_refresh);
    widget.link.removeListener(_refresh);
    addr.dispose();
    ssid.dispose();
    pass.dispose();
    super.dispose();
  }

  void _refresh() {
    if (mounted) setState(() {});
  }

  bool _robotMu(String s) => RegExp(r'cim|arslan|esp|robot', caseSensitive: false).hasMatch(s);

  Future<void> _scan() async {
    setState(() {
      scanning = true;
      nets = [];
      scanMsg = 'Taranıyor...';
    });
    final can = await WiFiScan.instance.canStartScan(askPermissions: true);
    if (can != CanStartScan.yes) {
      if (!mounted) return;
      setState(() {
        scanning = false;
        scanMsg = 'Konum (GPS) ve Wi-Fi iznini açın. (Android 2 dakikada en fazla 4 tarama izin verir.)';
      });
      return;
    }
    await WiFiScan.instance.startScan();
    await Future.delayed(const Duration(seconds: 3));
    final canGet = await WiFiScan.instance.canGetScannedResults(askPermissions: true);
    if (!mounted) return;
    if (canGet != CanGetScannedResults.yes) {
      setState(() {
        scanning = false;
        scanMsg = 'Wi-Fi listesi okunamadı.';
      });
      return;
    }
    final all = await WiFiScan.instance.getScannedResults();
    final best = <String, WiFiAccessPoint>{};
    for (final ap in all) {
      final n = ap.ssid.trim();
      if (n.isEmpty) continue;
      if (!best.containsKey(n) || ap.level > best[n]!.level) best[n] = ap;
    }
    final list = best.values.toList()
      ..sort((a, b) {
        final ra = _robotMu(a.ssid) ? 0 : 1;
        final rb = _robotMu(b.ssid) ? 0 : 1;
        return ra != rb ? ra - rb : b.level.compareTo(a.level);
      });
    if (!mounted) return;
    setState(() {
      nets = list;
      scanning = false;
      scanMsg = list.isEmpty ? 'Aktif Wi-Fi ağı bulunamadı.' : '${list.length} ağ bulundu.';
    });
  }

  void _openWifi([String? name]) {
    if (name != null) {
      ScaffoldMessenger.of(context)
        ..hideCurrentSnackBar()
        ..showSnackBar(SnackBar(content: Text('Açılan listeden "$name" ağını seçip bağlanın, sonra uygulamaya dönün.')));
    }
    AppSettings.openAppSettings(type: AppSettingsType.wifi);
  }

  Future<void> _saveAddr() async {
    widget.link.address = addr.text.trim();
    final p = await SharedPreferences.getInstance();
    await p.setString('addr', addr.text.trim());
  }

  void _msg(String t) {
    ScaffoldMessenger.of(context)
      ..hideCurrentSnackBar()
      ..showSnackBar(SnackBar(content: Text(t)));
  }

  @override
  Widget build(BuildContext context) {
    final link = widget.link;
    return Scaffold(
      appBar: AppBar(title: const Text('Ayarlar'), backgroundColor: C.card),
      body: ListView(
        padding: const EdgeInsets.all(12),
        children: [
          // TEMA
          _sec('Tema', [
            Wrap(
              spacing: 8,
              runSpacing: 8,
              children: [
                for (var i = 0; i < palettes.length; i++) _themeChip(i),
              ],
            ),
          ]),

          // BAĞLANTI ADRESİ
          _sec('Robot Bağlantısı', [
            TextField(
              controller: addr,
              keyboardType: TextInputType.url,
              onChanged: (_) => _saveAddr(),
              decoration: const InputDecoration(
                labelText: 'ESP32 adresi (IP:port)',
                prefixText: 'ws://',
                isDense: true,
                border: OutlineInputBorder(),
              ),
            ),
            const SizedBox(height: 10),
            Row(children: [
              Expanded(
                child: FilledButton.icon(
                  style: FilledButton.styleFrom(backgroundColor: C.ok, foregroundColor: Colors.white),
                  icon: const Icon(Icons.link, size: 18),
                  label: Text(link.connected ? 'Yeniden bağlan' : 'Bağlan'),
                  onPressed: link.connecting
                      ? null
                      : () async {
                          await _saveAddr();
                          link.connect(addr.text);
                          if (mounted) Navigator.pop(context);
                        },
                ),
              ),
              const SizedBox(width: 8),
              Expanded(
                child: OutlinedButton.icon(
                  icon: const Icon(Icons.wifi, size: 18),
                  label: const Text('Wi-Fi ayarları'),
                  onPressed: () => _openWifi(),
                ),
              ),
            ]),
          ]),

          // WI-FI TARAMA
          _sec('Etraftaki Wi-Fi Ağları', [
            Row(children: [
              Expanded(child: Text(scanMsg, style: ts(12, w: FontWeight.w600, c: C.sub))),
              FilledButton.tonalIcon(
                icon: scanning
                    ? const SizedBox(width: 14, height: 14, child: CircularProgressIndicator(strokeWidth: 2))
                    : const Icon(Icons.radar, size: 18),
                label: const Text('Tara'),
                onPressed: scanning ? null : _scan,
              ),
            ]),
            if (nets.isNotEmpty) const SizedBox(height: 6),
            for (final ap in nets)
              ListTile(
                dense: true,
                contentPadding: EdgeInsets.zero,
                leading: Icon(Icons.wifi, color: _robotMu(ap.ssid) ? C.accent : C.sub),
                title: Text(ap.ssid, style: ts(14, w: _robotMu(ap.ssid) ? FontWeight.w900 : FontWeight.w600)),
                subtitle: Text('${ap.level} dBm${_robotMu(ap.ssid) ? '  •  robot ağı olabilir' : ''}'),
                trailing: const Icon(Icons.open_in_new, size: 16),
                onTap: () => _openWifi(ap.ssid),
              ),
            Padding(
              padding: const EdgeInsets.only(top: 6),
              child: Text(
                'Android uygulamaların telefonu şifreli ağa doğrudan bağlamasına izin vermez; ağa dokununca telefonun Wi-Fi ekranı açılır.',
                style: ts(10, w: FontWeight.normal, c: C.dim),
              ),
            ),
          ]),

          // ESP32'YE WI-FI BİLGİSİ GÖNDER
          _sec("ESP32'ye Wi-Fi Bilgisi Gönder", [
            Text(
              "Robotu kendi modeminize bağlamak için ağ adı ve şifreyi ESP32'ye yollar. ESP32 yazılımınız {\"cmd\":\"WIFI\",\"ssid\":..,\"pass\":..} mesajını işlemeli.",
              style: ts(11, w: FontWeight.normal, c: C.sub),
            ),
            const SizedBox(height: 8),
            TextField(
              controller: ssid,
              decoration: const InputDecoration(labelText: 'Ağ adı (SSID)', isDense: true, border: OutlineInputBorder()),
            ),
            const SizedBox(height: 8),
            TextField(
              controller: pass,
              obscureText: true,
              decoration: const InputDecoration(labelText: 'Şifre', isDense: true, border: OutlineInputBorder()),
            ),
            const SizedBox(height: 10),
            SizedBox(
              width: double.infinity,
              child: FilledButton.icon(
                icon: const Icon(Icons.send, size: 18),
                label: const Text("ESP32'ye gönder"),
                onPressed: () {
                  if (ssid.text.trim().isEmpty) {
                    _msg('Ağ adını yazın.');
                  } else if (!link.sendWifiConfig(ssid.text.trim(), pass.text)) {
                    _msg('Önce robota bağlanın.');
                  } else {
                    _msg('Gönderildi. Cevap Günlük sekmesinde görünür.');
                  }
                },
              ),
            ),
          ]),
        ],
      ),
    );
  }

  Widget _themeChip(int i) {
    final p = palettes[i];
    final sel = themeNotifier.value == i;
    return GestureDetector(
      onTap: () => setTheme(i),
      child: Container(
        padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
        decoration: BoxDecoration(
          color: p.bg,
          borderRadius: BorderRadius.circular(12),
          border: Border.all(color: sel ? p.accent : C.line, width: sel ? 2.5 : 1),
        ),
        child: Row(mainAxisSize: MainAxisSize.min, children: [
          CircleAvatar(radius: 7, backgroundColor: p.accent),
          const SizedBox(width: 4),
          CircleAvatar(radius: 7, backgroundColor: p.ok),
          const SizedBox(width: 8),
          Text(p.name, style: ts(12, c: p.text)),
          if (sel) ...[
            const SizedBox(width: 6),
            Icon(Icons.check_circle, size: 16, color: p.accent),
          ],
        ]),
      ),
    );
  }

  Widget _sec(String title, List<Widget> kids) => Padding(
        padding: const EdgeInsets.only(bottom: 12),
        child: _Card(
          padding: const EdgeInsets.all(14),
          child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
            Text(title, style: ts(15, c: C.accent)),
            const SizedBox(height: 10),
            ...kids,
          ]),
        ),
      );
}

// ───────────────────── BASILI TUTMA BUTONU ─────────────────────
/// Basılıyken 150 ms'de bir komut yollar, bırakınca durdurur.
/// ESP32 tarafı 500 ms komut gelmezse motoru durdurmalı (fail-safe).
class HoldButton extends StatefulWidget {
  final String label;
  final IconData icon;
  final bool active, enabled;
  final VoidCallback onHold, onRelease;
  const HoldButton({
    super.key,
    required this.label,
    required this.icon,
    required this.active,
    required this.enabled,
    required this.onHold,
    required this.onRelease,
  });
  @override
  State<HoldButton> createState() => _HoldButtonState();
}

class _HoldButtonState extends State<HoldButton> {
  Timer? _t;
  bool _down = false;

  void _start() {
    if (!widget.enabled) {
      HapticFeedback.vibrate();
      return;
    }
    setState(() => _down = true);
    widget.onHold();
    _t?.cancel();
    _t = Timer.periodic(const Duration(milliseconds: 150), (_) => widget.onHold());
  }

  void _stop() {
    if (!_down) return;
    _t?.cancel();
    setState(() => _down = false);
    widget.onRelease();
  }

  @override
  void dispose() {
    if (_down) widget.onRelease();
    _t?.cancel();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final on = _down || widget.active;
    return Listener(
      onPointerDown: (_) => _start(),
      onPointerUp: (_) => _stop(),
      onPointerCancel: (_) => _stop(),
      child: Container(
        padding: const EdgeInsets.symmetric(vertical: 12),
        decoration: BoxDecoration(
          color: on ? C.ok : C.card2,
          borderRadius: BorderRadius.circular(10),
          border: Border.all(color: on ? C.okBorder : C.line),
        ),
        child: Column(children: [
          Icon(widget.icon, size: 24, color: widget.enabled ? (on ? Colors.white : C.accent) : C.dim),
          Text(
            widget.label,
            style: ts(13, c: on ? Colors.white : (widget.enabled ? C.text : C.dim)),
          ),
        ]),
      ),
    );
  }
}

// ───────────────────────── KART ─────────────────────────
class _Card extends StatelessWidget {
  final Widget child;
  final EdgeInsets padding;
  final Color? borderColor;
  final double borderWidth;
  const _Card({
    required this.child,
    this.padding = const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
    this.borderColor,
    this.borderWidth = 1,
  });
  @override
  Widget build(BuildContext context) => Container(
        width: double.infinity,
        padding: padding,
        decoration: BoxDecoration(
          color: C.card,
          borderRadius: BorderRadius.circular(14),
          border: Border.all(color: borderColor ?? C.line, width: borderWidth),
        ),
        child: child,
      );
}

// ───────────────────── ASLAN LOGOSU ─────────────────────
class LionPainter extends CustomPainter {
  @override
  void paint(Canvas canvas, Size s) {
    final w = s.width, h = s.height;
    final c = Offset(w / 2, h / 2);

    canvas.drawCircle(
      c,
      w * 0.48,
      Paint()
        ..shader = const RadialGradient(colors: [Color(0xFFD97706), Color(0xFF78350F), Color(0xFF291103)])
            .createShader(Rect.fromCircle(center: c, radius: w * 0.48)),
    );
    final ear = Paint()..color = const Color(0xFF3B1D08);
    canvas.drawCircle(Offset(w * 0.27, h * 0.24), w * 0.08, ear);
    canvas.drawCircle(Offset(w * 0.73, h * 0.24), w * 0.08, ear);
    canvas.drawOval(
      Rect.fromCenter(center: Offset(w * 0.5, h * 0.52), width: w * 0.54, height: h * 0.62),
      Paint()
        ..shader = const RadialGradient(colors: [Color(0xFFFCD34D), Color(0xFFD97706)])
            .createShader(Rect.fromLTWH(w * 0.23, h * 0.2, w * 0.54, h * 0.62)),
    );
    for (final x in [0.38, 0.62]) {
      canvas.drawCircle(Offset(w * x, h * 0.44), w * 0.05, Paint()..color = const Color(0xFF1C0A00));
      canvas.drawCircle(Offset(w * x, h * 0.44), w * 0.03, Paint()..color = const Color(0xFFFBBF24));
      canvas.drawCircle(Offset(w * x, h * 0.44), w * 0.015, Paint()..color = Colors.black);
    }
    final nose = Path()
      ..moveTo(w * 0.43, h * 0.57)
      ..lineTo(w * 0.57, h * 0.57)
      ..lineTo(w * 0.5, h * 0.65)
      ..close();
    canvas.drawPath(nose, Paint()..color = const Color(0xFF2A0E05));
    final mouth = Paint()
      ..color = const Color(0xFF2A0E05)
      ..style = PaintingStyle.stroke
      ..strokeWidth = 1.6
      ..strokeCap = StrokeCap.round;
    canvas.drawPath(
      Path()
        ..moveTo(w * 0.5, h * 0.65)
        ..lineTo(w * 0.5, h * 0.70)
        ..moveTo(w * 0.40, h * 0.71)
        ..quadraticBezierTo(w * 0.46, h * 0.74, w * 0.5, h * 0.70)
        ..quadraticBezierTo(w * 0.54, h * 0.74, w * 0.60, h * 0.71),
      mouth,
    );
  }

  @override
  bool shouldRepaint(covariant CustomPainter old) => false;
}
