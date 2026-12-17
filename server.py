# -*- coding: utf-8 -*-
"""
福袋倒计时·自动嗅探  ——  多直播间零依赖版
只用 Python 标准库 + Node(执行签名JS)。
功能：添加多个直播间(分享链接/房间号) → 各自匿名连抖音WebSocket → 解析福袋
      → 算开奖时刻 → 通过本地WebSocket按房间推给网页，多卡片独立倒计时。
仅供个人学习研究。
"""
import os, re, gzip, json, time, random, string, hashlib, threading, urllib.parse
import http.server, socketserver, socket
import hmac, base64, uuid
ADMIN_PASSWORD = os.environ.get('ADMIN_PASSWORD', '')
from socketserver import ThreadingMixIn

try:
    import requests
    HAVE_REQUESTS = True
except ImportError:
    HAVE_REQUESTS = False
    import urllib.request, http.cookiejar

from minipb import parse_pushframe, parse_response, parse_fudai, build_ack
from signer import get_sign_from_md5, get_a_bogus, DEFAULT_AB_UA

# 用户可选：贴入浏览器 Cookie 才能看到「超级福袋」等登录态福袋。
# 在容器环境变量 DOUYIN_COOKIE 里设置；留空则用匿名(只能看到普通福袋)。
DOUYIN_COOKIE = os.environ.get('DOUYIN_COOKIE', '').strip()
COOKIE_FILE = os.path.join(os.environ.get('STATE_DIR', '/app/state'), 'cookie.txt')
try:
    if os.path.exists(COOKIE_FILE):
        _ck = open(COOKIE_FILE, encoding='utf-8').read().strip()
        if _ck:
            DOUYIN_COOKIE = _ck          # 页面上保存过的优先
except Exception:
    pass


def save_cookie(v):
    """保存 Cookie 到 state 目录，并立即生效。"""
    global DOUYIN_COOKIE
    v = (v or '').strip()
    DOUYIN_COOKIE = v
    try:
        os.makedirs(os.path.dirname(COOKIE_FILE), exist_ok=True)
        with os.fdopen(os.open(COOKIE_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'w', encoding='utf-8') as f:
            f.write(v)
    except Exception as e:
        log('[诊断] 保存 Cookie 失败 %s:%s' % (type(e).__name__, str(e)[:60]))
    return cookie_status()


def restart_all_rooms():
    """Cookie 变了 → 断开重连所有房间（WS 握手要用新 Cookie）。"""
    with rooms_lock:
        items = list(rooms.items())
        for rid, st in items:
            st['stop'].set()
            rooms.pop(rid, None)
    log('Cookie 已更新，正在用新 Cookie 重连 %d 个直播间' % len(items))
    for rid, st in sorted(items, key=lambda pair: bool(pair[1].get('auto'))):
        if at_monitor_limit():
            log('Cookie 重连已达总监控上限 %d，剩余直播间暂不恢复' % monitor_limit())
            break
        add_room(st.get('input') or rid, auto=bool(st.get('auto')),
                 name=st.get('name',''), title=st.get('title',''),
                 author_id=st.get('author_id') or _author_ids.get(rid) or '',
                 web_rid=st.get('web_rid',''), resolved_room_id=st.get('room_id',''))
    save_rooms()

BASE = os.path.dirname(os.path.abspath(__file__))
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 Edg/140.0.0.0")
PORT = int(os.environ.get('PORT', 8765))

# 全局：多房间
rooms = {}                 # room_id -> {input,name,luckybox,status,error,stop,thread}
rooms_lock = threading.RLock()
clients = set()
clients_lock = threading.Lock()
LAST_CLIENT = {'ts': 0.0}
IDLE_SECONDS = 30


def touch_client():
    LAST_CLIENT['ts'] = time.time()


MONITOR_FILE = os.path.join(os.environ.get('STATE_DIR', '/app/state'), 'monitor.json')
_monitor_lock = threading.Lock()
try:
    with open(MONITOR_FILE, encoding='utf-8') as f:
        MONITOR_ENABLED = json.load(f).get('enabled') is True
except Exception:
    MONITOR_ENABLED = False

def check_monitor():
    if not MONITOR_ENABLED:
        raise RuntimeError('监控已暂停')

def set_monitor(enabled):
    global MONITOR_ENABLED
    with _monitor_lock:
        os.makedirs(os.path.dirname(MONITOR_FILE), exist_ok=True)
        with open(MONITOR_FILE + '.tmp', 'w', encoding='utf-8') as f:
            json.dump({'enabled': enabled}, f)
        os.replace(MONITOR_FILE + '.tmp', MONITOR_FILE)
        MONITOR_ENABLED = enabled
    with rooms_lock:
        for st in rooms.values():
            st['auto_quiet_at'] = None
            st['status'] = '等待恢复' if enabled else '已暂停'
            if not enabled:
                st['luckybox'] = None
    save_rooms()
    log('监控已开启' if enabled else '监控已暂停')
    broadcast_state()

def is_idle():
    """没有任何页面在连着时：暂停对抖音的所有请求。"""
    return not MONITOR_ENABLED or time.time() - LAST_CLIENT['ts'] > IDLE_SECONDS
logs = []
_diag_methods = {}   # 诊断：method -> 出现次数
_diag_frames = {}    # 诊断：ws opcode -> 出现次数
_noop_tipped = set()   # 已提示过“无福袋”的房间
_author_ids = {}         # room -> 主播 author_id（从 WS 的 RoomDataSync 里抠出来）
_web_rids = {}           # room -> web_rid（直播间短号，跳 App 用）
POLL_INTERVAL = float(os.environ.get('POLL_INTERVAL', '30'))  # 每房间轮询间隔（秒，固定 30 秒）
AUTO_IDLE_REMOVE_SEC = int(os.environ.get('AUTO_IDLE_REMOVE_SEC', '300'))  # 自动房间多少秒没福袋就删


# ---------- Cookie 状态检测 ----------
def cookie_status():
    """解析 DOUYIN_COOKIE 里 sid_guard 的过期时间，判断登录态是否失效。"""
    out = {'configured': bool(DOUYIN_COOKIE), 'expired': None,
           'update_allowed': os.environ.get('ALLOW_COOKIE_UPDATE') == '1',
           'expire_ts': 0, 'left_sec': None, 'expire_text': ''}
    if not DOUYIN_COOKIE:
        out['expired'] = True
        out['expire_text'] = '未配置 Cookie（只能看到普通福袋）'
        return out
    m = re.search(r'sid_guard=[^;]*?(?:%7C|\|)(\d{10})(?:%7C|\|)(\d+)', DOUYIN_COOKIE)
    if not m:
        out['expire_text'] = 'Cookie 里没有 sid_guard，无法判断有效期'
        return out
    # sid_guard 格式: sessionid|签发时间|有效秒数|到期日期
    exp = int(m.group(1)) + int(m.group(2))
    left = exp - int(time.time())
    out['expire_ts'] = exp
    out['left_sec'] = left
    out['expired'] = left <= 0
    out['expire_text'] = (time.strftime('%Y-%m-%d %H:%M', time.localtime(exp))
                          + ('（已过期 %d 分钟，请更新 DOUYIN_COOKIE）' % (-left // 60) if left <= 0
                             else '（还有 %d 小时 %d 分）' % (left // 3600, left % 3600 // 60)))
    return out


def log(msg):
    line = '[%s] %s' % (time.strftime('%H:%M:%S'), msg)
    logs.append(line)
    if len(logs) > 120:
        logs.pop(0)
    print(line, flush=True)
    broadcast({'type': 'log', 'msg': line})


def broadcast(obj):
    data = json.dumps(obj, ensure_ascii=False)
    with clients_lock:
        for c in list(clients):
            try:
                c.send_text(data)
            except Exception:
                pass


# ---------- HTTP 工具 ----------
def http_get(url, headers=None, timeout=12, allow_redirects=True):
    _pace_http()
    check_monitor()
    check_risk()
    if HAVE_REQUESTS:
        r = requests.get(url, headers=headers or {}, timeout=timeout,
                         allow_redirects=allow_redirects)
        inspect_response(r.status_code, r.headers)
        return r.text, r.url, r.cookies
    req = urllib.request.Request(url, headers=headers or {})
    if not allow_redirects:
        class NoRedir(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *a, **k):
                return None
        op = urllib.request.build_opener(NoRedir)
    else:
        op = urllib.request.build_opener()
    resp = guarded_open(op, req, timeout)
    return resp.read().decode('utf-8', 'ignore'), resp.geturl(), None


HTTP_MIN_GAP = float(os.environ.get('HTTP_MIN_GAP', '0.25'))  # 两次请求最小间隔（秒）
_http_gate_lock = threading.Lock()
_http_next_at = [0.0]


def _pace_http():
    """所有出站请求排队限速：15 个房间同时醒来不会一瞬间涌出 50 个请求。"""
    with _http_gate_lock:
        now = time.time()
        at = max(now, _http_next_at[0] + HTTP_MIN_GAP)
        _http_next_at[0] = at
    d = at - now
    if d > 0:
        time.sleep(d)


class Http:
    def __init__(self):
        if HAVE_REQUESTS:
            self.s = requests.Session()
        else:
            self.cj = http.cookiejar.CookieJar()
            self.op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.cj))

    def get(self, url, headers=None, timeout=12):
        _pace_http()
        check_monitor()
        check_risk()
        if HAVE_REQUESTS:
            r = self.s.get(url, headers=headers or {}, timeout=timeout)
            inspect_response(r.status_code, r.headers)
            return r.text, r.cookies
        req = urllib.request.Request(url, headers=headers or {})
        resp = guarded_open(self.op, req, timeout)
        return resp.read().decode('utf-8', 'ignore'), self.cj

    def cookie(self, name):
        if HAVE_REQUESTS:
            return self.s.cookies.get(name)
        for c in self.cj:
            if c.name == name:
                return c.value
        return None


RISK_UNTIL = {'ts': 0.0, 'level': 0, 'last': 0.0}


def risk_active():
    return bool(RISK_UNTIL.get('blocked'))


def check_risk():
    if risk_active():
        raise RuntimeError('平台限制：已停止出站请求')


def _mark_risk(why):
    if not risk_active():
        RISK_UNTIL.update(blocked=True, ts=253402300799, last=time.time())
        log('平台限制：停止请求，需人工检查后重启服务：' + why)


def inspect_response(status, headers):
    if status in (401, 403, 429, 444) or headers.get('bdturing-verify'):
        _mark_risk('HTTP %s' % status)
        check_risk()


def guarded_open(op, req, timeout):
    import urllib.error
    try:
        resp = op.open(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        inspect_response(e.code, e.headers)
        raise
    inspect_response(resp.status, resp.headers)
    return resp


def gen_ms_token(n=182):
    base = string.ascii_letters + string.digits + '-_'
    return ''.join(random.choice(base) for _ in range(n))


def get_ttwid(http):
    try:
        http.get('https://live.douyin.com/', {'User-Agent': UA})
        return http.cookie('ttwid')
    except Exception as e:
        log('获取ttwid失败: %s' % str(e)[:80])
        return None


def resolve_input(s):
    """输入分享口令/分享链接/房间号 → 返回 (room_id, 名称)。
    先从整段口令里正则提取 http(s) 链接，再跟随短链跳转解析；避开浏览器跨域。"""
    raw = (s or '').strip()
    name = ''
    work = raw
    # 1) 从任意口令文本里抠出 http(s) 链接（可能带中文前缀/尾巴）
    m = re.search(r'https?://[^\s]+', raw)
    if m:
        url = m.group(0).rstrip('.,;:!?，。；：！？）)"\'】')
        work = url
        # 2) 抖音短链/链接 → 服务端跟随跳转取最终URL
        if 'douyin.com' in url or 'amemv.com' in url:
            try:
                _, final, _ = http_get(url, {'User-Agent': UA}, timeout=12)
                work = final
            except Exception as e:
                log('短链解析失败: %s' % str(e)[:80])
                # 跳转失败也尝试直接从原URL/后续正则找数字
                work = url
    # 3) 从各种URL形式提取数字ID
    for pat in [r'webcast/reflow/(\d+)', r'live\.douyin\.com/(\d+)',
                r'/(\d{15,})', r'room_id[=:](\d+)']:
        mm = re.search(pat, work)
        if mm:
            return mm.group(1), name
    # 4) 兜底：从整段文本里找15位以上长数字
    mm = re.search(r'(\d{15,})', raw)
    if mm:
        return mm.group(1), name
    if work.isdigit():
        return work, name
    return None, name


def get_room_id(http, web_rid, ttwid):
    url = 'https://live.douyin.com/' + str(web_rid)
    headers = {'User-Agent': UA,
               'cookie': 'ttwid=%s; msToken=%s; __ac_nonce=0123407cc00a9e438deb4' % (ttwid, gen_ms_token())}
    try:
        text, _ = http.get(url, headers)
        m = re.search(r'roomId\\":\\"(\d+)\\"', text)
        if m:
            return m.group(1)
        m = re.search(r'"room_id"?\s*:\s*"?(\d+)', text)
        return m.group(1) if m else None
    except Exception as e:
        log('获取room_id失败: %s' % str(e)[:80])
        return None


def resolve_room(http, rid, ttwid):
    """长号(>=15位)已是真实room_id直接用；短号才去页面转换。"""
    rid = str(rid)
    if len(rid) >= 15 and rid.isdigit():
        return rid
    return get_room_id(http, rid, ttwid)


def gen_signature(wss):
    params = ('live_id,aid,version_code,webcast_sdk_version,room_id,sub_room_id,sub_channel_id,did_rule,'
              'user_unique_id,device_platform,device_type,ac,identity').split(',')
    qs = urllib.parse.urlparse(wss).query.split('&')
    wss_maps = {}
    for i in qs:
        if '=' in i:
            k, v = i.split('=', 1)
            wss_maps[k] = v
    param = ','.join('%s=%s' % (i, wss_maps.get(i, '')) for i in params)
    md5 = hashlib.md5(param.encode()).hexdigest()
    return get_sign_from_md5(md5)


def build_wss(room_id, uid):
    # f-string：URL 里的 %20 是字面量，不能用 % 格式化
    # cursor/fetch_time 用当前毫秒时间戳，否则服务端认为客户端已有历史消息而不补推（收不到连接前发出的福袋）
    now_ms = int(time.time() * 1000)
    cursor = f"d-1_u-1_fh-7392091211001140287_t-{now_ms}_r-1"
    return (f"wss://webcast100-ws-web-lq.douyin.com/webcast/im/push/v2/?app_name=douyin_web"
            f"&version_code=180800&webcast_sdk_version=1.0.14-beta.0"
            f"&update_version_code=1.0.14-beta.0&compress=gzip&device_platform=web&cookie_enabled=true"
            f"&screen_width=1536&screen_height=864&browser_language=zh-CN&browser_platform=Win32"
            f"&browser_name=Mozilla"
            f"&browser_version=5.0%20(Windows%20NT%2010.0;%20Win64;%20x64)%20AppleWebKit/537.36%20(KHTML,"
            f"%20like%20Gecko)%20Chrome/126.0.0.0%20Safari/537.36"
            f"&browser_online=true&tz_name=Asia/Shanghai"
            f"&cursor={cursor}"
            f"&internal_ext=internal_src:dim|wss_push_room_id:{room_id}|wss_push_did:{uid}"
            f"|first_req_ms:{now_ms - 9}|fetch_time:{now_ms}|seq:1|wss_info:0-{now_ms}-0-0|wrds_v:7392094459690748497"
            f"&host=https://live.douyin.com&aid=6383&live_id=1&did_rule=3&endpoint=live_pc&support_wrds=1"
            f"&user_unique_id={uid}&im_path=/webcast/im/fetch/&identity=audience"
            f"&need_persist_msg_count=30&insert_task_id=&live_reason=&room_id={room_id}&heartbeatDuration=0")


# ---------- WebSocket 客户端(连抖音) ----------
class MiniWSClient:
    def __init__(self, url, headers, on_msg):
        self.url, self.headers, self.on_msg = url, headers, on_msg
        self.sock = None
        self.stop = threading.Event()
        self._buf = b''
        self.frames = 0      # 诊断：收到的消息帧数
        self.bytes_total = 0 # 诊断：收到的总字节数

    def connect(self):
        import base64 as b64
        u = urllib.parse.urlparse(self.url)
        host = u.hostname
        port = u.port or 443
        path = u.path + ('?' + u.query if u.query else '')
        check_monitor()
        raw = socket.create_connection((host, port), timeout=12)
        ctx = ssl.create_default_context()
        self.sock = ctx.wrap_socket(raw, server_hostname=host)
        key = b64.b64encode(os.urandom(16)).decode()
        req = ('GET %s HTTP/1.1\r\n' % path
               + 'Host: %s\r\n' % host
               + 'Upgrade: websocket\r\nConnection: Upgrade\r\n'
               + 'Sec-WebSocket-Key: %s\r\n' % key
               + 'Sec-WebSocket-Version: 13\r\n'
               + ''.join('%s: %s\r\n' % (k, v) for k, v in self.headers.items())
               + '\r\n')
        self.sock.sendall(req.encode())
        resp = b''
        while b'\r\n\r\n' not in resp:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise IOError('握手无响应')
            resp += chunk
        head = resp.split(b'\r\n\r\n')[0].decode('latin1')
        if '101' not in head.split('\r\n')[0]:
            status = head.split(' ')[1]
            if status in ('401','403','429','444') or 'bdturing-verify' in head.lower():
                _mark_risk('WebSocket 握手受限')
            raise IOError('握手失败: ' + head.split('\r\n')[0])
        self._buf = resp.split(b'\r\n\r\n', 1)[1]

    def _recv_exact(self, n):
        while len(self._buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise IOError('连接断开')
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def send_binary(self, data):
        import struct
        mask = os.urandom(4)
        n = len(data)
        head = bytearray([0x82])
        if n < 126:
            head.append(0x80 | n)
        elif n < 65536:
            head.append(0x80 | 126); head += struct.pack('!H', n)
        else:
            head.append(0x80 | 127); head += struct.pack('!Q', n)
        head += mask
        self.sock.sendall(bytes(head) + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def send_ping(self, data=b'hb'):
        mask = os.urandom(4)
        n = len(data)
        head = bytearray([0x89, 0x80 | n]) + mask
        self.sock.sendall(bytes(head) + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def _ping_loop(self):
        while not self.stop.wait(5):
            try:
                self.send_ping(b'hb')
            except Exception:
                break

    def loop(self):
        import struct
        # 心跳放独立线程；recv 设为阻塞，避免 socket 12 秒超时把正常连接误判断开
        try:
            self.sock.settimeout(None)
        except Exception:
            pass
        threading.Thread(target=self._ping_loop, daemon=True).start()
        started = time.time()
        while not self.stop.is_set():
            try:
                b1, b2 = self._recv_exact(2)
            except Exception:
                break
            opcode = b1 & 0x0F
            masked = b2 & 0x80
            ln = b2 & 0x7F
            if ln == 126:
                ln = struct.unpack('!H', self._recv_exact(2))[0]
            elif ln == 127:
                ln = struct.unpack('!Q', self._recv_exact(8))[0]
            mask = self._recv_exact(4) if masked else None
            payload = self._recv_exact(ln)
            if mask:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            # 诊断：统计帧类型（每 200 帧打一次，避免刷屏）
            _diag_frames[opcode] = _diag_frames.get(opcode, 0) + 1
            if sum(_diag_frames.values()) % 200 == 0:
                log('[诊断] WS帧统计 %s' % dict(_diag_frames))
            if opcode in (0x1, 0x2):
                self.frames += 1
                self.bytes_total += len(payload)
                self.on_msg(payload, self)
            elif opcode == 0x8:
                break
        log('[诊断] 连接结束: 存活%.1fs, 收帧%d, 收字节%d' % (
            time.time() - started, self.frames, self.bytes_total))
        self.close()

    def close(self):
        self.stop.set()
        try:
            if self.sock:
                try:
                    self.sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                self.sock.close()
        except Exception:
            pass


def make_on_msg(room_id, st):
    def on_msg(payload, wsclient):
        if not MONITOR_ENABLED or st['stop'].is_set(): return
        try:
            pf = parse_pushframe(payload)
            if not pf['payload']:
                return
            try:
                raw = gzip.decompress(pf['payload'])
            except Exception as ge:
                log('[诊断] 房间%s gzip解压失败: %s' % (room_id, str(ge)[:60]))
                return
            resp = parse_response(raw)
            if resp['need_ack']:
                try:
                    wsclient.send_binary(build_ack(pf['log_id'], resp['internal_ext']))
                except Exception:
                    pass
            msgs = resp['messages']
            # 诊断：统计所有 method（每种首次出现打印一次，之后每 100 次打一次）
            for m in msgs:
                if st['stop'].is_set():
                    return
                method = m['method'] or '(空method)'
                # 电商福袋要用 author_id：从 RoomDataSync 里的 URL 参数抠出来
                _pl = m.get('payload') or b''
                if b'author_id' in _pl and room_id not in _author_ids:
                    _mm = re.search(rb'author_id(?:%3D|=)(\d{10,20})', _pl)
                    if _mm:
                        remember_author(room_id, st, _mm.group(1).decode())
                c = _diag_methods.get(method, 0) + 1
                _diag_methods[method] = c
                if c == 1 or c % 100 == 0:
                    log('[诊断] 房间%s method=%s 第%d次 payload=%dB' % (
                        room_id, method, c, len(m.get('payload') or b'')))
                # 兼容两类福袋：普通LuckyBox + 电商超级福袋(Lottery)
                info = parse_fudai(method, m['payload'])
                if info:
                    annotate_box(info)
                    with rooms_lock:
                        if rooms.get(room_id) is not st or st['stop'].is_set():
                            return
                        st['luckybox'] = info
                    save_rooms()
                    kind = '超级福袋' if info.get('kind') == 'lottery' else '福袋'
                    log('房间%s 捕获%s「%s」→ 开奖 %s (估总时长 %s 分钟)' % (
                        room_id, kind, info.get('title') or '未命名', int(info['win_at']),
                        info.get('duration_min')))
                    broadcast({'type': 'luckybox', 'room': room_id, 'data': info})
                elif 'LuckyBox' in method or 'Lottery' in method:
                    # 福袋类消息但没解析出时间：打印完整字段便于排错
                    log('[诊断] 房间%s 福袋类消息 %s 未解析出时间, payload=%s' % (
                        room_id, method, (m.get('payload') or b'')[:80].hex()))
        except Exception as e:
            # 诊断：不再吞异常，打印类型与信息
            log('[诊断] 房间%s 消息处理异常 %s: %s' % (
                room_id, type(e).__name__, str(e)[:120]))
    return on_msg


STATE_DIR = os.environ.get('STATE_DIR', '/app/state')
ROOMS_FILE = os.path.join(STATE_DIR, 'rooms.json')
BLACKLIST_FILE = os.path.join(STATE_DIR, 'blacklist.json')
_blacklist = []  # 仅由用户主动拉黑/解除时写入；使用 rooms_lock 保护
FAVORITES_FILE = os.path.join(STATE_DIR, 'favorites.json')
_favorites = []  # 仅由用户收藏及取消；与黑名单独立，黑名单始终优先


def _identity_ids(*values):
    return {str(v).strip() for v in values if v and str(v).strip().isdigit()}


def _room_identity(key, st):
    return (_identity_ids(key, st.get('room_id'), st.get('web_rid'), _web_rids.get(key)),
            str(st.get('author_id') or _author_ids.get(key) or ''))


def _blacklist_match_locked(ids, author_id=''):
    return next((entry for entry in _blacklist
                 if (author_id and entry.get('author_id') == str(author_id))
                 or ids.intersection(entry['room_ids'])), None)


def _favorite_match_locked(ids, author_id=''):
    return next((entry for entry in _favorites
                 if (author_id and entry.get('author_id') == str(author_id))
                 or ids.intersection(entry['room_ids'])), None)


def is_favorite(room_id='', author_id='', web_rid=''):
    with rooms_lock:
        return _favorite_match_locked(_identity_ids(room_id, web_rid), str(author_id or '')) is not None


def favorites_snapshot():
    with rooms_lock:
        return [dict(e, room_ids=list(e['room_ids']),
                     blocked=bool(_blacklist_match_locked(set(e['room_ids']), e['author_id'])))
                for e in _favorites]


def load_favorites():
    with rooms_lock:
        try:
            with open(FAVORITES_FILE, encoding='utf-8') as f:
                entries = json.load(f)['entries']
        except FileNotFoundError:
            entries = []
        if not isinstance(entries, list) or any(
                not isinstance(e, dict) or not isinstance(e.get('id'), str)
                or not isinstance(e.get('room_ids'), list)
                or not all(isinstance(v, str) and v.isdigit() for v in e['room_ids'])
                or not isinstance(e.get('author_id'), str)
                for e in entries):
            raise ValueError('收藏文件格式错误，请检查 state/favorites.json')
        _favorites[:] = entries


def _save_favorites_locked(entries):
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = FAVORITES_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump({'entries': entries}, f, ensure_ascii=False, indent=2)
    os.replace(tmp, FAVORITES_FILE)
    _favorites[:] = entries


def set_favorite(key, enabled):
    # 显式设置目标状态，防止重复点击或重试反转状态。
    with rooms_lock:
        st = rooms.get(key)
        if st is None:
            return None
        ids, aid = _room_identity(key, st)
        matches = [e for e in _favorites if
                   (aid and e['author_id'] == aid) or ids.intersection(e['room_ids'])]
        if enabled:
            for e in matches:
                ids.update(e['room_ids'])
                aid = aid or e['author_id']
            entry = {'id': matches[0]['id'] if matches else uuid.uuid4().hex,
                     'author_id': aid, 'room_ids': sorted(ids),
                     'name': st.get('name') or st.get('title') or key,
                     'created_at': matches[0]['created_at'] if matches else int(time.time())}
            _save_favorites_locked([e for e in _favorites if e not in matches] + [entry])
        else:
            entry = None
            if matches:
                _save_favorites_locked([e for e in _favorites if e not in matches])
    log(('已收藏主播：' if enabled else '已取消收藏：') + (st.get('name') or key))
    broadcast_state()
    return {'favorite': enabled, 'entry': entry}


def remove_favorite(entry_id):
    with rooms_lock:
        entry = next((e for e in _favorites if e['id'] == entry_id), None)
        if entry is None:
            return False
        _save_favorites_locked([e for e in _favorites if e['id'] != entry_id])
    log('已取消收藏：%s' % entry['name'])
    broadcast_state()
    return True


def is_blacklisted(room_id='', author_id='', web_rid=''):
    with rooms_lock:
        return _blacklist_match_locked(_identity_ids(room_id, web_rid), str(author_id or '')) is not None


def blacklist_snapshot():
    with rooms_lock:
        return [dict(e, room_ids=list(e['room_ids'])) for e in _blacklist]


def load_blacklist():
    # 先加载持久化黑名单，再恢复房间/启动自动筛选。
    with rooms_lock:
        try:
            with open(BLACKLIST_FILE, encoding='utf-8') as f:
                entries = json.load(f)['entries']
        except FileNotFoundError:
            entries = []
        if not isinstance(entries, list) or any(
                not isinstance(e, dict) or not isinstance(e.get('id'), str)
                or not isinstance(e.get('room_ids'), list)
                or not all(isinstance(v, str) and v.isdigit() for v in e['room_ids'])
                or not isinstance(e.get('author_id'), str)
                for e in entries):
            raise ValueError('黑名单文件格式错误，请检查 state/blacklist.json')
        _blacklist[:] = entries


def _save_blacklist_locked(entries):
    # 先成功写盘，再修改内存和监控列表，避免写入失败时界面误报已拉黑。
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = BLACKLIST_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump({'entries': entries}, f, ensure_ascii=False, indent=2)
    os.replace(tmp, BLACKLIST_FILE)
    _blacklist[:] = entries


def blacklist_room(key):
    # 用户手动拉黑；已知主播 ID 优先，同时记录当前房间号和短号。
    with rooms_lock:
        st = rooms.get(key)
        if st is None:
            return None
        ids, aid = _room_identity(key, st)
        # 合并重复条目；不按昵称匹配，避免误伤同名主播。
        matches = [e for e in _blacklist if
                   (aid and e.get('author_id') == aid) or ids.intersection(e['room_ids'])]
        for e in matches:
            ids.update(e['room_ids'])
            aid = aid or e.get('author_id', '')
        entry = {'id': matches[0]['id'] if matches else uuid.uuid4().hex,
                 'author_id': aid, 'room_ids': sorted(ids),
                 'name': st.get('name') or st.get('title') or key,
                 'created_at': matches[0]['created_at'] if matches else int(time.time())}
        _save_blacklist_locked([e for e in _blacklist if e not in matches] + [entry])
        # 同一主播若已有多个直播间卡片，一并移除。
        removed = []
        for k, other in list(rooms.items()):
            other_ids, other_aid = _room_identity(k, other)
            if k == key or ids.intersection(other_ids) or (aid and other_aid == aid):
                other['stop'].set()
                rooms.pop(k)
                removed.append(k)
        save_rooms()
    log('已手动拉黑：%s%s' % (entry['name'], '' if aid else '（暂未获取主播 ID，仅记录已知房间号）'))
    broadcast_state()
    return entry, removed


def unblock_room(entry_id):
    with rooms_lock:
        entry = next((e for e in _blacklist if e['id'] == entry_id), None)
        if entry is None:
            return False
        _save_blacklist_locked([e for e in _blacklist if e['id'] != entry_id])
    log('已解除拉黑：%s' % entry['name'])
    return True


def stop_if_blacklisted(key, st):
    # 主动添加的新房间可能在原有解析过程中才获得已拉黑的身份。
    # 这里只匹配用户创建的条目，不自动新增黑名单。
    with rooms_lock:
        if rooms.get(key) is not st or st['stop'].is_set():
            return st['stop'].is_set()
        ids, aid = _room_identity(key, st)
        if not _blacklist_match_locked(ids, aid):
            return False
        st['stop'].set()
        rooms.pop(key, None)
        save_rooms()
    log('直播间%s 已在手动黑名单中，停止监控' % key)
    broadcast_state()
    return True


def remember_author(key, st, aid):
    # 缓存现有接口已返回的主播 ID，不发起额外查询。
    if not aid:
        return
    with rooms_lock:
        if rooms.get(key) is not st or st['stop'].is_set():
            return
        st['author_id'] = str(st.get('author_id') or aid)
        _author_ids[key] = st['author_id']
        ids, stable = _room_identity(key, st)
        entry = _favorite_match_locked(ids, stable)
        if entry and not entry['author_id']:
            try:
                updated = dict(entry, author_id=stable, room_ids=sorted(ids.union(entry['room_ids'])))
                _save_favorites_locked([updated if e['id'] == entry['id'] else e for e in _favorites])
            except OSError:
                pass  # 收藏保留原始房间号；不影响原有监控
    stop_if_blacklisted(key, st)


def save_rooms():
    """把监控列表写到磁盘，容器重启后自动恢复。"""
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        with rooms_lock:
            data = {'rooms': [{'input': st.get('input') or st['room_id'],
                               'auto': bool(st.get('auto')), 'name': st.get('name',''), 'title': st.get('title',''),
                               'room_id': st.get('room_id') or '',
                               'web_rid': st.get('web_rid') or '',
                               'author_id': str(st.get('author_id') or _author_ids.get(key) or ''),
                               'luckybox': st.get('luckybox')} for key, st in rooms.items()]}
            tmp = ROOMS_FILE + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=1)
            os.replace(tmp, ROOMS_FILE)
    except Exception as e:
        log('[诊断] 保存房间列表失败 %s:%s' % (type(e).__name__, str(e)[:60]))


def add_room(raw, auto=False, name='', title='', initial=None, author_id='', web_rid='', resolved_room_id=''):
    """添加一个直播间（API 与启动恢复共用）。返回 (rid, 状态)。"""
    if at_monitor_limit():
        return None, 'full'
    rid, resolved_name = resolve_input(raw)
    name = name or resolved_name
    if not rid:
        return None, 'bad'
    with rooms_lock:
        ids = _identity_ids(rid, web_rid, resolved_room_id)
        if _blacklist_match_locked(ids, str(author_id or '')):
            return rid, 'blocked'
        known_ids, known_authors = tracked_ids()
        if ids.intersection(known_ids) or (auto and author_id and str(author_id) in known_authors):
            return rid, 'dup'
        if len(rooms) >= monitor_limit():
            return rid, 'full'
        # 清除同 key 的旧缓存，避免误用之前开播留下的身份。
        _author_ids.pop(rid, None)
        _web_rids.pop(rid, None)
        st = {'input': raw, 'room_id': resolved_room_id or rid, 'name': name or '', 'title': title, 'luckybox': annotate_box(initial) if initial else None,
              'status': '连接中', 'stop': threading.Event(),
              'thread': None, 'poll_thread': None, 'auto': bool(auto),
              'web_rid': web_rid or (str(rid) if len(str(rid)) <= 13 else ''),
              'author_id': str(author_id or '')}
        rooms[rid] = st
        remember_author(rid, st, author_id)
    t = threading.Thread(target=ws_worker, args=(rid, st), daemon=True)
    p = threading.Thread(target=poll_worker, args=(rid, st), daemon=True)
    with rooms_lock:
        st['thread'] = t
        st['poll_thread'] = p
    t.start()
    p.start()
    log(('自动筛选加入直播间 %s' if auto else '添加直播间 %s') % rid)
    broadcast_state()
    return rid, 'ok'


def load_rooms():
    """启动时恢复上次的监控列表。"""
    try:
        with open(ROOMS_FILE, encoding='utf-8') as f:
            data = json.load(f)
    except Exception:
        return
    items = data.get('rooms')
    if items is None:  # 兼容旧格式
        items = [{'input': x, 'auto': False} for x in (data.get('inputs') or [])]
    log('恢复上次的监控列表：%d 个房间' % len(items))
    # 超过新上限时，优先恢复手动添加的房间，其次收藏主播；不额外查身份。
    items = sorted(items, key=lambda it: (bool(it.get('auto')), not is_favorite(
        it.get('room_id'), it.get('author_id'), it.get('web_rid'))) if isinstance(it, dict) else (False, True))
    for idx, it in enumerate(items):
        if at_monitor_limit():
            log('已达总监控上限 %d，剩余 %d 个历史直播间未恢复' % (monitor_limit(), len(items)-idx))
            break
        try:
            raw = it.get('input') if isinstance(it, dict) else it
            auto = bool(it.get('auto')) if isinstance(it, dict) else False
            rid, state = add_room(((it.get('room_id') or raw) if auto else it.get('web_rid') or it.get('room_id') or raw) if isinstance(it, dict) else raw,
                                  auto=auto, name=it.get('name','') if isinstance(it,dict) else '',
                                  title=it.get('title','') if isinstance(it,dict) else '',
                                  author_id=it.get('author_id','') if isinstance(it,dict) else '',
                                  web_rid=it.get('web_rid','') if isinstance(it,dict) else '',
                                  resolved_room_id=it.get('room_id','') if isinstance(it,dict) else '')
            if state != 'ok':
                continue
            if rid and isinstance(it, dict):
                with rooms_lock:
                    if rid in rooms:
                        rooms[rid]['input'] = raw
                        if it.get('room_id'): rooms[rid]['room_id'] = it['room_id']
                        if it.get('web_rid'): rooms[rid]['web_rid'] = it['web_rid']
            if isinstance(it, dict) and it.get('luckybox') and rid:
                lb = it['luckybox']
                if MONITOR_ENABLED and lb.get('win_at', 0) > time.time():
                    with rooms_lock:
                        if rid in rooms:
                            rooms[rid]['luckybox'] = lb
        except Exception as e:
            log('[诊断] 恢复房间 %s 失败 %s' % (it, str(e)[:50]))


# ---------- 自动筛选有超级福袋的直播间 ----------
SCAN_CFG = {'max_viewers': 100, 'limit': 3, 'max_total': 10, 'keyword': '',
            'enabled': False, 'interval_min': 5}


def monitor_limit():
    try:
        value = int(SCAN_CFG.get('max_total', 10))
        return value if 1 <= value <= 200 else 10
    except (ValueError, TypeError):
        return 10


def at_monitor_limit():
    with rooms_lock:
        return len(rooms) >= monitor_limit()

SCAN_FILE = os.path.join(STATE_DIR, 'scan.json')
SCAN_STATE = {'running': False, 'last': '尚未筛选', 'last_time': 0}
_scan_lock = threading.Lock()


def load_scan_cfg():
    try:
        with open(SCAN_FILE, encoding='utf-8') as f:
            d = json.load(f)
        for k in SCAN_CFG:
            if k in d:
                SCAN_CFG[k] = d[k]
        SCAN_CFG['max_total'] = monitor_limit()
    except Exception:
        pass


def save_scan_cfg(config=None):
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = SCAN_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(SCAN_CFG if config is None else config, f, ensure_ascii=False, indent=1)
    os.replace(tmp, SCAN_FILE)


def _viewer_count(d):
    try:
        v = (d.get('room_view_stats') or {}).get('display_value')
        if v is not None:
            return int(v)
    except Exception:
        pass
    try:
        return int(d.get('user_count') or 0)
    except Exception:
        return 0


def tracked_ids():
    """返回所有已跟踪房间的标识：key、已解析的 room_id、web_rid，以及对应主播 id。"""
    ids = set()
    authors = set()
    with rooms_lock:
        for k, st in rooms.items():
            ids.add(str(k))
            for f in ('room_id', 'web_rid'):
                v = st.get(f)
                if v:
                    ids.add(str(v))
            a = st.get('author_id') or _author_ids.get(k)
            if a:
                authors.add(str(a))
    return ids, authors


def scan_rooms(trigger='manual'):
    """去推荐 feed 里找「有超级福袋」「在线人数少」的直播间，自动加入（auto=True）。"""
    if SCAN_STATE.get('running'):
        return
    if time.time() < RISK_UNTIL['ts']:
        log('⚠️ 正在风控冷却期，跳过本次自动筛选')
        return
    if is_idle():
        log('页面未打开（自动暂停中），跳过本次自动筛选')
        return
    if not _scan_lock.acquire(blocking=False):
        return
    SCAN_STATE['running'] = True
    try:
        if at_monitor_limit():
            msg = '已达总监控上限 %d，跳过本次筛选（未请求推荐流）' % monitor_limit()
            SCAN_STATE.update(last=msg, last_time=time.time())
            log('🔍 ' + msg)
            return
        cfg = dict(SCAN_CFG)
        maxv = int(cfg.get('max_viewers') or 100)
        limit = max(1, int(cfg.get('limit') or 3))
        kw = (cfg.get('keyword') or '').strip()
        http = Http()
        h = {'User-Agent': DEFAULT_AB_UA, 'Referer': 'https://live.douyin.com/',
             'Accept': 'application/json'}
        if DOUYIN_COOKIE:
            h['Cookie'] = DOUYIN_COOKIE
        cands = []
        seen = set()
        skipped = set()
        for off in (0, 12, 24, 36):
            if is_idle() or risk_active() or at_monitor_limit(): break
            if len(cands) >= 40:
                break
            url = ('https://live.douyin.com/webcast/feed/?aid=6383&app_name=douyin_web'
                   '&live_id=1&device_platform=web&count=12&offset=%d' % off)
            try:
                t, _ = http.get(url, h, timeout=12)
                d = json.loads(t)
            except Exception as e:
                log('[诊断] 筛选 feed 失败 %s:%s' % (type(e).__name__, str(e)[:50]))
                continue
            for it in (d.get('data') or []):
                dd = it.get('data') or {}
                rid = str(dd.get('id_str') or '')
                ow = dd.get('owner') or {}
                aid = str(ow.get('id_str') or '')
                web_rid = str(ow.get('web_rid') or dd.get('web_rid') or '')
                if not web_rid.isdigit(): web_rid = ''
                if not rid or not aid:
                    continue
                if is_blacklisted(rid, aid, web_rid):
                    skipped.add(rid)
                    continue
                v = _viewer_count(dd)
                if v > maxv:
                    continue
                nick = (ow.get('nickname') or '').strip()
                title = (dd.get('title') or '').strip()
                if kw and kw not in nick and kw not in title:
                    continue
                if rid in seen:
                    continue
                seen.add(rid)
                cands.append({'room_id': rid, 'author_id': aid, 'nickname': nick,
                              'title': title, 'viewers': v, 'web_rid': web_rid})
        # 收藏只在原有推荐列表及原有筛选条件内优先；不增加推荐页数/请求。
        cands.sort(key=lambda x: (not is_favorite(x['room_id'], x['author_id'], x.get('web_rid')), x['viewers']))
        added = 0
        checked = 0
        for c in cands:
            if added >= limit or at_monitor_limit():
                break
            if is_blacklisted(c['room_id'], c['author_id'], c.get('web_rid')):
                skipped.add(c['room_id'])
                continue
            known_ids, known_authors = tracked_ids()
            if str(c['room_id']) in known_ids or str(c.get('author_id') or '') in known_authors:
                continue
            checked += 1
            if is_idle() or risk_active() or at_monitor_limit():
                break
            info, _ = fetch_lottery_info(http, c['room_id'])
            if is_blacklisted(c['room_id'], c['author_id'], c.get('web_rid')):
                skipped.add(c['room_id'])
                continue
            if at_monitor_limit():
                break
            if not info and DOUYIN_COOKIE and not risk_active():
                info = fetch_ecom_lottery(http, c['room_id'], c['author_id'])
            if info and info.get('win_at', 0) <= time.time():
                info = None
            if info and MONITOR_ENABLED:
                rid, state = add_room(c['room_id'], auto=True,
                                      name=c['nickname'] or c['title'], title=c['title'], initial=info,
                                      author_id=c['author_id'], web_rid=c.get('web_rid') or '')
                if state == 'full':
                    break
                if state == 'blocked':
                    skipped.add(c['room_id'])
                if state == 'ok':
                    added += 1
                    log('🔍 自动筛选命中：%s（%d 人，福袋剩 %d 秒）' % (
                        c['nickname'] or c['room_id'], c['viewers'], info['delay']))
            time.sleep(0.35)
        msg = ('筛选完成：候选 %d 个，检查 %d 个，加入 %d 个，黑名单跳过 %d 个（人数<%d%s）' % (
            len(cands), checked, added, len(skipped), maxv, ('，关键词=' + kw) if kw else ''))
        with rooms_lock:
            msg += ' · 当前监控 %d/%d' % (len(rooms), monitor_limit())
        SCAN_STATE['last'] = msg
        SCAN_STATE['last_time'] = time.time()
        log('🔍 ' + msg)
        if added:
            save_rooms()
        broadcast_state()
    except Exception as e:
        log('[诊断] 筛选异常 %s:%s' % (type(e).__name__, str(e)[:80]))
        SCAN_STATE['last'] = '筛选出错：%s' % str(e)[:80]
    finally:
        SCAN_STATE['running'] = False
        _scan_lock.release()


def scan_loop():
    while True:
        time.sleep(15)
        try:
            if MONITOR_ENABLED and SCAN_CFG.get('enabled'):
                iv = max(1, int(SCAN_CFG.get('interval_min') or 5)) * 60
                if time.time() - SCAN_STATE['last_time'] >= iv and not SCAN_STATE['running']:
                    scan_rooms('auto')
        except Exception:
            pass


def ws_worker(room_id, st):
    http = Http()
    uid = str(random.randint(700000000000000000, 900000000000000000))
    backoff = 3
    if st['stop'].wait(random.uniform(0.2, 4.0)):
        return   # 错峰启动
    while not st['stop'].is_set():
        while not st['stop'].is_set() and (is_idle() or risk_active()):
            with rooms_lock:
                st['status'] = '已暂停'
            st['stop'].wait(random.uniform(2, 7))
        if st['stop'].is_set():
            break
        try:
            ttwid = get_ttwid(http)
            if not ttwid:
                with rooms_lock:
                    st['status'] = '等待网络'
                st['stop'].wait(backoff); backoff = min(backoff * 2, 30); continue
            if st['stop'].is_set():
                break
            rid = resolve_room(http, room_id, ttwid)
            if not rid:
                with rooms_lock:
                    st['status'] = '未开播/解析失败'
                st['stop'].wait(backoff); backoff = min(backoff * 2, 30); continue
            with rooms_lock:
                st['status'] = '监听中'
                st['room_id'] = rid
            if stop_if_blacklisted(room_id, st):
                break
            log('房间%s 就绪 → room_id=%s' % (room_id, rid))
            wss = build_wss(rid, uid)
            sig = gen_signature(wss)
            wss += '&signature=' + sig
            log('[诊断] 房间%s 连接中 签名长度=%d room_id=%s' % (
                room_id, len(sig or ''), rid))
            # 关键：WS 也要带上完整登录 Cookie，否则只会推匿名可见的消息，
            # 超级福袋/电商福袋(WebcastLotteryMessage) 不会下发
            if DOUYIN_COOKIE:
                ck = DOUYIN_COOKIE
                if 'ttwid=' not in ck:
                    ck = 'ttwid=' + ttwid + '; ' + ck
            else:
                ck = 'ttwid=' + ttwid
            client = MiniWSClient(wss, {'cookie': ck, 'user-agent': UA},
                                  make_on_msg(room_id, st))
            connect_at = time.time()
            check_risk()
            if st['stop'].is_set():
                break
            client.connect()
            if st['stop'].is_set():
                client.close()
                break
            backoff = 3
            with rooms_lock:
                st['status'] = '已连接'
            broadcast_state()
            log('[诊断] 房间%s 握手成功,开始收消息' % room_id)
            def _watch_idle(cl, st_=st):
                while not cl.stop.is_set():
                    if st_['stop'].is_set() or is_idle() or risk_active():
                        with rooms_lock:
                            st_['status'] = '已暂停'
                        cl.close()
                        return
                    time.sleep(2)
            threading.Thread(target=_watch_idle, args=(client,), daemon=True).start()
            client.loop()
        except Exception as e:
            with rooms_lock:
                st['status'] = '连接异常: %s' % str(e)[:60]
            log('房间%s 连接异常: %s' % (room_id, str(e)[:100]))
        if st['stop'].is_set():
            break
        with rooms_lock:
            st['status'] = '重连中'
        st['stop'].wait(backoff)
    log('房间%s 监听线程退出' % room_id)


def fetch_lottery_info(http, room_id):
    """调抖音 lottery_info 接口拿当前福袋。返回标准化 info 或 None。
       福袋信息不依赖WebSocket增量推送——定时轮询此接口可抓到连接前已发的福袋。"""
    ms_token = gen_ms_token()
    # 参数顺序固定；签名 UA 与请求 UA 必须一致(用 DEFAULT_AB_UA)
    query = ('aid=6383'
             '&app_name=douyin_web&live_id=1&device_platform=web&language=zh-CN'
             '&enter_from=web_live&cookie_enabled=true'
             '&screen_width=1680&screen_height=1050&browser_language=zh-CN'
             '&browser_platform=MacIntel&browser_name=Chrome&browser_version=150.0.0.0'
             '&query_from=1&msToken=' + ms_token + '&room_id=' + str(room_id))
    try:
        ab = get_a_bogus(query, DEFAULT_AB_UA) or ''
        full = ('https://live.douyin.com/webcast/lottery/melon/lottery_info/?'
                + query + '&a_bogus=' + urllib.parse.quote(ab))
        headers = {
            'User-Agent': DEFAULT_AB_UA,
            'Referer': 'https://live.douyin.com/',
            'Accept': 'application/json, text/plain, */*',
        }
        # 普通福袋匿名即可见，不携带登录 Cookie（减少账号被风控的暴露面）
        text, _ = http.get(full, headers, timeout=10)
        if not text:
            return None, '空响应(签名或IP风控,可试设DOUYIN_COOKIE)'
        data = json.loads(text)
        li = ((data.get('data') or {}).get('lottery_info')) or {}
        if not li:
            # 合法响应但无福袋：区分是否带登录 cookie，给一次诊断提示
            return None, '__noop__'
        draw = int(li.get('draw_time') or 0)
        cur = int(li.get('current_time') or 0)
        if draw <= 0:
            return None, '无draw_time'
        # 服务端时间优先校准：用 current_time 与本机时间的差修正开奖时刻
        offset = (cur - int(time.time())) if cur > 0 else 0
        win_at = draw - offset
        prize = ((li.get('prize_info') or {}).get('name')) or ''
        # 提取口令（conditions里type=3）
        keyword = ''
        for c in (li.get('conditions') or []):
            if str(c.get('type')) == '3' and c.get('content'):
                keyword = c['content']; break
        title = prize or ('口令:' + keyword if keyword else '福袋')
        return {
            'box_id': str(li.get('lottery_id') or ''),
            'win_at': win_at,
            'delay': max(0, draw - cur),
            'title': title,
            'keyword': keyword,
            'kind': 'lottery', 'category': 'ordinary',
        }, ''
    except Exception as e:
        return None, '%s:%s' % (type(e).__name__, str(e)[:60])


# ---------- 福袋列表（电商/超级福袋通道，官方页面用的第二个接口） ----------
_BOX_Q_BASE = ("aid=6383&app_name=douyin_web&live_id=1&device_platform=web&language=zh-CN"
               "&enter_from=link_share&cookie_enabled=true&screen_width=1707&screen_height=1067"
               "&browser_language=zh-CN&browser_platform=Win32&browser_name=Edge"
               "&browser_version=158.0.0.0&os_name=Windows&os_version=10")


def fetch_box_list(http, room_id):
    """GET /webcast/luckybox/box/list/ —— 官方 web 页面拉「超级福袋」列表用的接口。
       返回 (info, raw)：info 标准化后与 lottery_info 一致；raw 是原始 data。"""
    q = (_BOX_Q_BASE + "&room_id=" + str(room_id)
         + "&user_unique_id=" + str(random.randint(700000000000000000, 900000000000000000))
         + "&enter_from_merge=link_share&is_ad=0&enter_method=direct_open"
         + "&action_type=click&pc_client_type=1&msToken=" + gen_ms_token(180))
    try:
        ab = get_a_bogus(q, DEFAULT_AB_UA) or ''
        full = 'https://live.douyin.com/webcast/luckybox/box/list/?%s&a_bogus=%s' % (
            q, urllib.parse.quote(ab))
        h = {'User-Agent': DEFAULT_AB_UA, 'Referer': 'https://live.douyin.com/',
             'Accept': 'application/json, text/plain, */*'}
        # 同上：匿名请求
        text, _ = http.get(full, h, timeout=10)
        if not text:
            return None, None
        d = json.loads(text)
        data = d.get('data')
        if isinstance(data, dict):
            data = list(data.values()) if data else []
        if not data:
            return None, None
        info = _normalize_box_list(data)
        return info, data
    except Exception as e:
        return None, {'error': '%s:%s' % (type(e).__name__, str(e)[:80])}


def _normalize_box_list(data):
    """从 luckybox/box/list 的数据里猜出福袋的标题和开奖时间（结构未知，用启发式）。"""
    found = {}

    def walk(o, depth=0):
        if depth > 5 or found.get('win_at'):
            return
        if isinstance(o, dict):
            t = None
            for k, v in o.items():
                if isinstance(v, (int, float)) and v > 1000000000 and v < 3000000000:
                    if re.search(r'(draw|end|award|expire|finish).*time', k, re.I):
                        t = int(v)
                if isinstance(v, str) and k.lower() in ('title', 'name', 'box_name', 'prize_name', 'desc'):
                    found.setdefault('title', v[:40])
            if t:
                found['win_at'] = t
                found['kind'] = 'lottery'
            for v in o.values():
                walk(v, depth + 1)
        elif isinstance(o, list):
            for v in o:
                walk(v, depth + 1)

    walk(data)
    if not found.get('win_at'):
        return None
    now = int(time.time())
    return {'box_id': str(found.get('box_id') or ''), 'win_at': found['win_at'],
            'delay': max(0, found['win_at'] - now),
            'title': found.get('title') or '超级福袋',
            'keyword': '', 'kind': 'lottery'}


# ---------- 电商超级福袋（/live/promotions/page/ 的商品列表里的 lottery_info） ----------
_ECOM_Q = ("device_platform=webapp&aid=6383&channel=channel_pc_web&room_id=%s&author_id=%s"
           "&offset=%s&limit=%s&pc_client_type=1&pc_libra_divert=Windows&update_version_code=170400"
           "&version_code=320100&version_name=32.1.0&cookie_enabled=true&screen_width=1707"
           "&screen_height=1067&browser_language=zh-CN&browser_platform=Win32&browser_name=Edge"
           "&browser_version=158.0.0.0&browser_online=true&os_name=Windows&os_version=10"
           "&platform=PC&msToken=%s")


def fetch_ecom_lottery(http, room_id, author_id, hint_pages=None, stop=None):
    """GET /live/promotions/page/ —— 官方「全部商品」列表，其中 lottery_info 就是超级福袋。
       注意：网页版只能看到，参与会提示「请前往抖音APP参与抽奖」。"""
    if not DOUYIN_COOKIE or not room_id or not author_id:
        return None
    h = {'User-Agent': DEFAULT_AB_UA, 'Referer': 'https://live.douyin.com/',
         'Accept': 'application/json'}
    if DOUYIN_COOKIE:
        h['Cookie'] = DOUYIN_COOKIE
    best = None
    try:
        # 一次拉 100 条基本能覆盖（实测福袋在第 46 项）；只有超大商品列表才翻页
        pages = ((0, 100),)
        if hint_pages:
            pages = tuple(hint_pages) + pages
        for (offset, limit) in pages:
            if stop is not None and stop.is_set(): return None
            q = _ECOM_Q % (room_id, author_id, offset, limit, gen_ms_token(180))
            ab = get_a_bogus(q, DEFAULT_AB_UA) or ''
            full = 'https://live.douyin.com/live/promotions/page/?%s&a_bogus=%s' % (
                q, urllib.parse.quote(ab))
            text, _ = http.get(full, h, timeout=12)
            if not text:
                continue
            d = json.loads(text)
            cand = _scan_ecom_lottery(d)
            if cand and (best is None or cand['win_at'] < best['win_at']):
                best = cand
            if best:
                break
    except Exception as e:
        log('[诊断] 房间%s ecom 福袋查询异常 %s:%s' % (room_id, type(e).__name__, str(e)[:60]))
        return None
    if best is None:
        return None
    return best


def _scan_ecom_lottery(d):
    """从 promotions/page 响应里挑出福袋商品（lottery=true 且有 lottery_info.open_time）。"""
    if True:
        best = None

        def walk(o):
            nonlocal best
            if isinstance(o, dict):
                li = o.get('lottery_info')
                if isinstance(li, dict) and li.get('open_time'):
                    cand = {'open_time': int(li.get('open_time') or 0),
                            'server_time': int(li.get('server_time') or 0),
                            'title': str(o.get('title') or '超级福袋'),
                             'metadata': prize_metadata(o, li),
                            'activity_id': str(li.get('activity_id') or ''),
                            'status': li.get('activity_status')}
                    if cand['open_time'] > (cand['server_time'] or time.time()) and (best is None or cand['open_time'] < best['open_time']):
                        best = cand
                for v in o.values():
                    walk(v)
            elif isinstance(o, list):
                for v in o:
                    walk(v)

        walk(d)
        if not best:
            return None
        now = int(time.time())
        offset = best['server_time'] - now if best['server_time'] else 0
        win_at = best['open_time'] - offset
        if win_at <= now - 30:
            return None
        return {'box_id': best['activity_id'], 'win_at': win_at,
                'delay': max(0, win_at - now), 'title': best['title'],
                'keyword': '', 'kind': 'ecom', **best['metadata']}


def get_author_id(http, web_rid):
    """用 web_rid 调 room/web/enter 拿主播 author_id（电商福袋接口必填）。"""
    q = ('aid=6383&app_name=douyin_web&live_id=1&device_platform=web&language=zh-CN'
         '&enter_from=link_share&cookie_enabled=true&screen_width=1707&screen_height=1067'
         '&browser_language=zh-CN&browser_platform=Win32&browser_name=Edge'
         '&browser_version=158.0.0.0&os_name=Windows&os_version=10'
         '&web_rid=%s&msToken=%s') % (web_rid, gen_ms_token(180))
    try:
        ab = get_a_bogus(q, DEFAULT_AB_UA) or ''
        full = 'https://live.douyin.com/webcast/room/web/enter/?%s&a_bogus=%s' % (
            q, urllib.parse.quote(ab))
        h = {'User-Agent': DEFAULT_AB_UA, 'Referer': 'https://live.douyin.com/',
             'Accept': 'application/json'}
        if DOUYIN_COOKIE:
            h['Cookie'] = DOUYIN_COOKIE
        text, _ = http.get(full, h, timeout=12)
        d = json.loads(text)
        rooms = ((d.get('data') or {}).get('data') or [])
        if rooms:
            r0 = rooms[0]
            owner = r0.get('owner') or {}
            return {'author_id': owner.get('id_str') or r0.get('owner_user_id_str'),
                    'room_id': r0.get('id_str'),
                    'nickname': (owner.get('nickname') or '').strip()}
    except Exception as e:
        log('[诊断] web_rid=%s 取 author_id 失败 %s:%s' % (web_rid, type(e).__name__, str(e)[:60]))
    return None


def get_author_from_feed(http, room_id, want_name=False, stop=None):
    """兜底：从推荐 feed 里按 room_id 找主播 id（有些房间的 WS 消息里不带 author_id）。"""
    q = ('aid=6383&app_name=douyin_web&live_id=1&device_platform=web&count=12&offset=%s'
         '&msToken=%s')
    for off in (0, 12, 24, 36):
        if stop is not None and stop.is_set(): return None
        try:
            full = 'https://live.douyin.com/webcast/feed/?' + (
                q % (off, gen_ms_token(180)))
            h = {'User-Agent': DEFAULT_AB_UA, 'Referer': 'https://live.douyin.com/',
                 'Accept': 'application/json'}
            if DOUYIN_COOKIE:
                h['Cookie'] = DOUYIN_COOKIE
            text, _ = http.get(full, h, timeout=10)
            if not text:
                continue
            d = json.loads(text)
            for item in (d.get('data') or []):
                dd = item.get('data') or {}
                if str(dd.get('id_str')) == str(room_id):
                    ow = dd.get('owner') or {}
                    aid = ow.get('id_str') or dd.get('owner_user_id_str')
                    if aid:
                        if want_name:
                            return {'author_id': str(aid),
                                    'nickname': (ow.get('nickname') or '').strip()}
                        return str(aid)
        except Exception:
            continue
    return None


def get_author_from_page(http, room_id, stop=None):
    """兜底 2：分享页/网页里自带 author_id 或主播 uid。"""
    for u in ('https://webcast.amemv.com/douyin/webcast/reflow/%s' % room_id,
              'https://live.douyin.com/%s' % room_id):
        if stop is not None and stop.is_set(): return None
        try:
            h = {'User-Agent': UA}
            if DOUYIN_COOKIE:
                h['Cookie'] = DOUYIN_COOKIE
            text, _ = http.get(u, h, timeout=12)
            if not text:
                continue
            for pat in (r'author_id=?(\d{10,20})', r'author_id%3D(\d{10,20})',
                        r'"author_id"\s*:\s*"?(\d{10,20})'):
                m = re.search(pat, text)
                if m:
                    return m.group(1)
        except Exception:
            continue
    return None


def get_room_info(http, room_id):
    """reflow 接口：同时拿到 主播昵称 + 主播 id（长短号都能查）。"""
    try:
        u = ('https://webcast.amemv.com/webcast/room/reflow/info/?room_id=%s'
             '&type_id=0&live_id=1&app_id=1128&version_code=320100&device_platform=android'
             % room_id)
        h = {'User-Agent': ('Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) '
                            'AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 '
                            'Mobile/15E148 Safari/604.1'),
             'Referer': 'https://webcast.amemv.com/'}
        t, _ = http.get(u, h, timeout=10)
        if not t:
            return {}
        d = json.loads(t)
        data = d.get('data') or {}
        room = data.get('room') or {}
        ow = room.get('owner') or data.get('owner') or {}
        return {'nickname': (ow.get('nickname') or '').strip(),
                'owner_id': str(ow.get('id') or '') or '',
                'title': (room.get('title') or '').strip()}
    except Exception:
        return {}


def get_room_name(http, room_id):
    """取直播间名称：手机端 reflow 接口最稳（长号也能查）。"""
    try:
        u = ('https://webcast.amemv.com/webcast/room/reflow/info/?room_id=%s'
             '&type_id=0&live_id=1&app_id=1128&version_code=320100&device_platform=android'
             % room_id)
        h = {'User-Agent': ('Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) '
                            'AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 '
                            'Mobile/15E148 Safari/604.1'),
             'Referer': 'https://webcast.amemv.com/'}
        t, _ = http.get(u, h, timeout=10)
        if not t:
            return ''
        d = json.loads(t)
        data = d.get('data') or {}
        room = data.get('room') or {}
        # 主播昵称优先（room.owner 一定带；有的版本放在 data.owner）
        for cand in ((room.get('owner') or {}), (data.get('owner') or {}),
                     (data.get('anchor') or {})):
            nm = (cand.get('nickname') or '').strip()
            if nm:
                return nm
        return (room.get('title') or '').strip()   # 实在没有昵称才用直播标题
    except Exception:
        return ''


def prize_metadata(product, lottery):
    # Only explicit text is classified; unknown products remain unknown.
    text = ' '.join(str(x.get(k) or '') for x in (product, lottery) for k in ('title','name','description','prize_name','prize_type'))
    category = 'coupon' if re.search(r'优惠券|券码|低价购|购买资格|代金券|折扣券', text) else ('virtual' if re.search(r'兑换码|会员卡|充值卡|虚拟商品', text) else 'ecom_unknown')
    prices = {}
    for key in ('original_price_text','coupon_price_text','discount_text'):
        for obj in (lottery, product):
            v = obj.get(key)
            if isinstance(v, str) and re.search(r'元|¥|￥', v):
                prices[key] = v[:80]; break
    return {'category': category, 'prices': prices}


def annotate_box(info):
    """给福袋补上首次发现时间、估算总时长（按常见 3/5/10/15/20/30/45/60 分钟归类）。"""
    try:
        if not info.get('first_seen'):
            info['first_seen'] = int(time.time())
        if info.get('win_at'):
            dur = info['win_at'] - info['first_seen']
            cands = [3, 5, 10, 15, 20, 30, 45, 60]
            info['duration_min'] = min(cands, key=lambda m: abs(m * 60 - dur))
            info['duration_est'] = int(round(dur / 60.0))
    except Exception:
        pass
    return info


def poll_worker(room_id, st):
    """定时轮询福袋：每 5 秒查三路接口 ——
       1) /webcast/lottery/melon/lottery_info/  普通福袋
       2) /webcast/luckybox/box/list/           超级/电商福袋列表
       3) /live/promotions/page/                电商「全部商品」里的 lottery_info.open_time
    """
    http = Http()
    last_sig = ''
    log('[诊断] 房间%s 轮询线程启动' % room_id)
    if st['stop'].wait(random.uniform(0.2, 4.0)):
        return
    while not st['stop'].is_set() and is_idle():
        st['stop'].wait(1)
    if st['stop'].is_set(): return
    # 起线程立刻解析一次名称/主播 id（reflow 接口，1 个请求）
    try:
        _i0 = get_room_info(http, st.get('room_id') or room_id)
        if _i0.get('owner_id'):
            remember_author(room_id, st, _i0['owner_id'])
        if _i0.get('title'):
            st['title'] = _i0['title']
        if _i0.get('nickname'):
            with rooms_lock:
                st['name'] = _i0['nickname']
            log('房间%s 名称：%s' % (room_id, _i0['nickname']))
    except Exception:
        pass
    # 电商超级福袋需要 author_id，只有 web_rid（短号）查得到
    author_info = None
    if st['stop'].is_set(): return
    if len(str(room_id)) <= 13:
        author_info = get_author_id(http, room_id)
        if author_info:
            remember_author(room_id, st, author_info.get('author_id'))
            log('[诊断] 房间%s 解析作者: author_id=%s room_id=%s' % (
                room_id, author_info.get('author_id'), author_info.get('room_id')))
    while not st['stop'].is_set():
        if is_idle():
            if st.get('auto'):
                st['auto_quiet_at'] = None      # 页面没开不算“没福袋”
            st['stop'].wait(random.uniform(2, 7))
            continue
        if time.time() < RISK_UNTIL['ts']:
            if st.get('auto'):
                st['auto_quiet_at'] = None      # 风控期间不算
            st['stop'].wait(min(30, max(5, RISK_UNTIL['ts'] - time.time())))
            continue

        # 已经捕获到正在倒计时的福袋：不再请求该房间，直接睡到开奖时刻
        cur = st.get('luckybox')
        if cur and cur.get('win_at'):
            now = time.time()
            if cur['win_at'] > now:
                st['stop'].wait(max(1, min(30, cur['win_at'] - now)))
                continue
            if cur['win_at'] < now - 5:
                with rooms_lock:
                    if rooms.get(room_id) is st and st.get('luckybox'):
                        st['luckybox'] = None
                save_rooms()
                broadcast_state()
                continue

        info, err = fetch_lottery_info(http, room_id)
        if st['stop'].is_set(): break

        if not info:
            binfo, braw = fetch_box_list(http, room_id)
            if binfo:
                info = binfo
                err = ''
            elif braw and not isinstance(braw, list):
                log('[诊断] 房间%s box/list 异常 %s' % (room_id, str(braw)[:120]))

        if st['stop'].is_set(): break
        # WS 线程可能稍后才拿到 author_id，每轮都重试读取
        if not (author_info and author_info.get('author_id')):
            aid = _author_ids.get(room_id)
            if not aid and room_id not in rooms:
                aid = None
            if not aid:
                for k, v in _author_ids.items():
                    if str(k) == str(room_id):
                        aid = v; break
            if not aid and len(str(room_id)) <= 13:
                ai = get_author_id(http, room_id)
                if ai and ai.get('author_id'):
                    remember_author(room_id, st, ai['author_id'])
                    with rooms_lock:
                        if rooms.get(room_id) is st and not st['stop'].is_set():
                            _web_rids[room_id] = str(room_id)
                            st['web_rid'] = str(room_id)
                    aid = ai['author_id']
            if st['stop'].is_set(): break
            if not aid:
                # 每 12 轮（约 1 分钟）从 feed 兜底找一次
                poll_worker._feed_try = getattr(poll_worker, '_feed_try', 0) + 1
                if poll_worker._feed_try % 12 == 1:
                    fa = get_author_from_feed(http, room_id, stop=st['stop']) or get_author_from_page(http, room_id, stop=st['stop'])
                    if fa:
                        remember_author(room_id, st, fa)
                        aid = fa
            if aid:
                author_info = {'author_id': aid, 'room_id': st.get('room_id') or room_id,
                               'nickname': (author_info or {}).get('nickname', '')}
                log('[诊断] 房间%s 获得 author_id=%s' % (room_id, aid))


        if st['stop'].is_set(): break
        # 解析直播间名称（拿到一次就缓存；没拿到时每 5 轮再试，避免多余请求）
        if (not st.get('name') or room_id not in _author_ids) and st.get('cyc', 0) % 5 == 0:
            info2 = get_room_info(http, st.get('room_id') or room_id)
            if info2.get('title'):
                st['title'] = info2['title']
            nm = info2.get('nickname') or ''
            # reflow 里的主播 id 正好用来查电商福袋
            if info2.get('owner_id'):
                remember_author(room_id, st, info2['owner_id'])
            if st['stop'].is_set(): break
            if not nm:
                nm = (author_info or {}).get('nickname') or ''
            if not nm:
                fi = get_author_from_feed(http, room_id, want_name=True, stop=st['stop'])
                if isinstance(fi, dict):
                    nm = fi.get('nickname') or ''
            if not nm:
                nm = info2.get('title') or ''
            if nm:
                with rooms_lock:
                    st['name'] = nm
                log('房间%s 名称：%s' % (room_id, nm))
                broadcast_state()

        # reflow 刚才可能补到了 author_id，刷新一次
        if not (author_info and author_info.get('author_id')) and room_id in _author_ids:
            author_info = {'author_id': _author_ids[room_id],
                           'room_id': st.get('room_id') or room_id}

        if st['stop'].is_set(): break
        st['cyc'] = st.get('cyc', 0) + 1
        # 电商接口需要登录态、每次 1 个请求，且每 2 轮（约 25 秒）查一次，降低风控压力
        _ecom_every = 2  # 每 2 轮查一次电商福袋（普通≈24秒，低频≈60秒）
        if (not info and author_info and author_info.get('author_id')
                and st['cyc'] % _ecom_every == 1):
            einfo = fetch_ecom_lottery(http, author_info.get('room_id') or room_id,
                                       author_info.get('author_id'),
                                       st.get('ecom_hint'), stop=st['stop'])
            if einfo:
                info = einfo
                err = ''

        if st['stop'].is_set(): break
        # 之前捕获的福袋如果已经开奖（接口可能不再返回它），也要清掉，否则页面一直停在 00:00
        cur = st.get('luckybox')
        if cur and cur.get('win_at') and cur['win_at'] < int(time.time()) - 5:
            with rooms_lock:
                if rooms.get(room_id) is st and st.get('luckybox'):
                    st['luckybox'] = None
            save_rooms()
            info = None
            last_sig = ''
            broadcast_state()

        if not MONITOR_ENABLED:
            continue
        if info and info['win_at'] < int(time.time()) - 5:
            # 福袋已开奖，接口还会返回它一会儿 —— 清掉，避免页面一直停在 00:00
            with rooms_lock:
                if rooms.get(room_id) is st and st.get('luckybox'):
                    st['luckybox'] = None
            info = None
            last_sig = ''
            broadcast_state()

        if info:
            sig = '%s|%d' % (info.get('box_id'), info['win_at'])
            if sig != last_sig:
                last_sig = sig
                info['first_seen'] = int(time.time())
                annotate_box(info)
                with rooms_lock:
                    if rooms.get(room_id) is not st or st['stop'].is_set():
                        break
                    st['luckybox'] = info
                    st['auto_quiet_at'] = None
                save_rooms()
                log('房间%s 轮询捕获福袋「%s」→ 开奖 %s (首次发现距开奖约 %d 分钟，估总时长 %s 分钟)' % (
                    room_id, info['title'], int(info['win_at']),
                    max(1, int((info['win_at'] - info['first_seen']) / 60)),
                    info.get('duration_min')))
                broadcast({'type': 'luckybox', 'room': room_id, 'data': info})
        elif err == '__noop__':
            if room_id not in _noop_tipped:
                _noop_tipped.add(room_id)
                cs = cookie_status()
                if cs.get('expired'):
                    tip = ('接口正常但未见福袋，且登录 Cookie %s。' % cs.get('expire_text', '不可用'))
                elif not DOUYIN_COOKIE:
                    tip = '接口正常但未见福袋。普通福袋匿名可见；「超级福袋」请配置 DOUYIN_COOKIE。'
                else:
                    tip = '接口正常但当前无福袋，持续监测中（福袋开始后 5 秒内会出现）'
                log('[诊断] 房间%s %s' % (room_id, tip))
        elif err:
            poll_worker._errc = getattr(poll_worker, '_errc', 0) + 1
            if poll_worker._errc % 10 == 1:
                log('[诊断] 房间%s 轮询 %s' % (room_id, err))
        if not MONITOR_ENABLED:
            st['auto_quiet_at'] = None
            st['luckybox'] = None
            continue
        # 自动筛选加入的房间：连续 AUTO_IDLE_REMOVE_SEC 秒没有福袋就自动移除
        if st.get('auto'):
            now = time.time()
            cur2 = st.get('luckybox')
            if cur2 and cur2.get('win_at', 0) > now:
                st['auto_quiet_at'] = None      # 正在倒计时，不算没福袋
            else:
                if not st.get('auto_quiet_at'):
                    st['auto_quiet_at'] = now
                elif now - st['auto_quiet_at'] >= AUTO_IDLE_REMOVE_SEC:
                    with rooms_lock:
                        if rooms.get(room_id) is st:
                            rooms.pop(room_id, None)
                    st['stop'].set()
                    save_rooms()
                    broadcast_state()
                    log('自动筛选房间 %s 连续 %d 秒没有福袋，自动移除' % (
                        st.get('name') or room_id, AUTO_IDLE_REMOVE_SEC))
                    break

        # 固定 30 秒一轮 + 随机抖动
        st['stop'].wait(POLL_INTERVAL + random.random() * 5)
    log('[诊断] 房间%s 轮询线程退出' % room_id)

def broadcast_state():
    with rooms_lock:
        snap = rooms_snapshot()
    broadcast({'type': 'rooms', 'rooms': snap,
               'idle': is_idle(), 'monitor_enabled': MONITOR_ENABLED,
               'poll_interval': POLL_INTERVAL, 'max_total': monitor_limit()})


def rooms_snapshot():
    out = []
    for rid, st in rooms.items():
        out.append({'input': st['input'], 'room': rid,
                    'room_id': st.get('room_id', ''), 'status': st['status'] if MONITOR_ENABLED else '已暂停',
                    'luckybox': st['luckybox'] if MONITOR_ENABLED else None, 'web_rid': st.get('web_rid') or '',
                    'name': st.get('name') or '', 'title': st.get('title') or '', 'auto': bool(st.get('auto')),
                    'author_id': st.get('author_id') or _author_ids.get(rid) or '',
                    'favorite': bool(_favorite_match_locked(*_room_identity(rid, st))),
                    'auto_quiet_at': st.get('auto_quiet_at')})
    return out


# ---------- 本地 WebSocket 服务端(推网页) ----------
class LocalWS:
    def __init__(self, sock):
        self.sock = sock

    def send_text(self, text):
        import struct
        data = text.encode('utf-8')
        head = bytearray([0x81])
        n = len(data)
        if n < 126:
            head.append(n)
        elif n < 65536:
            head.append(126); head += struct.pack('!H', n)
        else:
            head.append(127); head += struct.pack('!Q', n)
        self.sock.sendall(bytes(head) + data)

    def recv_frame(self):
        import struct
        h = self.sock.recv(2)
        if len(h) < 2:
            return None
        ln = h[1] & 0x7F
        if ln == 126:
            ln = struct.unpack('!H', self.sock.recv(2))[0]
        elif ln == 127:
            ln = struct.unpack('!Q', self.sock.recv(8))[0]
        data = b''
        while len(data) < ln:
            chunk = self.sock.recv(ln - len(data))
            if not chunk:
                return None
            data += chunk
        return h[0] & 0x0F, data

    def loop(self):
        try:
            while True:
                f = self.recv_frame()
                if f is None or f[0] == 0x8:
                    break
                touch_client()   # 页面心跳或任何上行帧都算“有人在看”
        except Exception:
            pass
        with clients_lock:
            clients.discard(self)


# ---------- HTTP 服务 ----------
class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _html(self):
        with open(os.path.join(BASE, 'index.html'), 'rb') as f:
            body = f.read()
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        # 手机上很容易吃到旧缓存，强制不缓存
        self.send_header('Cache-Control', 'no-store, must-revalidate')
        self.send_header('Pragma', 'no-cache')
        self.send_header('Expires', '0')
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        expected = 'Basic ' + base64.b64encode(('admin:' + ADMIN_PASSWORD).encode()).decode()
        if ADMIN_PASSWORD and hmac.compare_digest(self.headers.get('Authorization', ''), expected):
            return True
        self.send_response(401)
        self.send_header('WWW-Authenticate', 'Basic realm="Fudai"')
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        return False

    def _same_origin(self):
        origin = self.headers.get('Origin')
        host = self.headers.get('Host', '')
        if origin and origin in ('http://' + host, 'https://' + host):
            return True
        self._json({'ok': False, 'msg': '来源验证失败'}, 403)
        return False

    def do_GET(self):
        if not self._authorized(): return
        u = urllib.parse.urlparse(self.path)
        path = u.path
        qs = urllib.parse.parse_qs(u.query)
        if path in ('/', '/index.html'):
            touch_client()
            self._html()
        elif path == '/api/status':
            _was_idle = is_idle()
            touch_client()
            with rooms_lock:
                snap = rooms_snapshot()
            self._json({'rooms': snap, 'logs': logs[-40:], 'server_time': time.time(),
                        'cookie': cookie_status(),
                        'idle': _was_idle, 'monitor_enabled': MONITOR_ENABLED,
                        'poll_interval': POLL_INTERVAL, 'max_total': monitor_limit()})
        elif path == '/api/debug':
            self._json({'last_client_age': round(time.time() - LAST_CLIENT['ts'], 1),
                        'clients': len(clients), 'idle': is_idle(),
                        'risk_until': RISK_UNTIL['ts']})
        elif path == '/api/cookie':
            self._json(cookie_status())
        elif path == '/api/blacklist':
            self._json({'ok': True, 'entries': blacklist_snapshot()})
        elif path == '/api/favorites':
            self._json({'ok': True, 'entries': favorites_snapshot()})
        elif path == '/api/scan/status':
            self._json({'ok': True, 'config': SCAN_CFG, 'state': SCAN_STATE})
        elif path == '/api/list':
            touch_client()
            with rooms_lock:
                snap = rooms_snapshot()
            self._json({'ok': True, 'rooms': snap})
        elif path == '/ws':
            if self._same_origin(): self._ws_upgrade()
        else:
            self.send_response(404); self.end_headers()

    def _ws_upgrade(self):
        key = ''
        for line in self.headers.get_all('Sec-WebSocket-Key') or []:
            key = line
        if not key:
            self.send_response(400); self.end_headers(); return
        import base64 as b64
        accept = b64.b64encode(hashlib.sha1(
            (key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest()).decode()
        self.send_response(101)
        self.send_header('Upgrade', 'websocket')
        self.send_header('Connection', 'Upgrade')
        self.send_header('Sec-WebSocket-Accept', accept)
        self.end_headers()
        self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        ws = LocalWS(self.connection)
        touch_client()
        with clients_lock:
            clients.add(ws)
        with rooms_lock:
            snap = rooms_snapshot()
        ws.send_text(json.dumps({'type': 'init', 'rooms': snap, 'logs': logs[-40:],
                                 'server_time': time.time(), 'monitor_enabled': MONITOR_ENABLED,
                                 'max_total': monitor_limit()}, ensure_ascii=False))
        ws.loop()
        self.close_connection = True

    def do_POST(self):
        if not self._authorized() or not self._same_origin(): return
        u = urllib.parse.urlparse(self.path)
        path = u.path
        qs = urllib.parse.parse_qs(u.query, keep_blank_values=True)
        body = b''
        try:
            n = int(self.headers.get('Content-Length') or 0)
            if n > 0:
                body = self.rfile.read(min(n, 200000))
        except Exception:
            body = b''
        if path == '/api/monitor':
            val = qs.get('enabled', [''])[0]
            if val not in ('0', '1'):
                self._json({'ok': False}, 400); return
            try:
                set_monitor(val == '1')
            except OSError:
                self._json({'ok': False, 'msg': '无法保存监控设置'}, 500); return
            self._json({'ok': True, 'monitor_enabled': MONITOR_ENABLED})
        elif path == '/api/scan/config':
            with rooms_lock:
                config = dict(SCAN_CFG)
                for k in ('max_viewers', 'limit', 'interval_min', 'max_total'):
                    if k in qs:
                        try:
                            value = int(qs[k][0])
                            if value < 1 or (k == 'max_total' and value > 200):
                                raise ValueError()
                            config[k] = value
                        except (ValueError, TypeError):
                            self._json({'ok': False, 'msg': '筛选数值必须为正整数，总监控上限为 1–200'}, 400); return
                if 'keyword' in qs: config['keyword'] = qs['keyword'][0]
                if 'enabled' in qs: config['enabled'] = qs['enabled'][0] not in ('0', 'false', 'no', '')
                if int(config.get('max_total', 10)) < len(rooms):
                    self._json({'ok': False, 'msg': '当前有 %d 个直播间，请先移除到新上限以内' % len(rooms)}, 409); return
                try:
                    save_scan_cfg(config)
                except OSError:
                    self._json({'ok': False, 'msg': '保存筛选配置失败'}, 500); return
                SCAN_CFG.update(config)
            log('自动筛选配置：人数<%s，一次加入%s个，总上限%s个，关键词=%r，定时=%s（%s分钟）' % (
                config['max_viewers'], config['limit'], monitor_limit(), config['keyword'],
                '开' if config['enabled'] else '关', config['interval_min']))
            broadcast_state()
            self._json({'ok': True, 'config': config})
        elif path == '/api/scan/now':
            if not MONITOR_ENABLED:
                self._json({'ok': False, 'msg': '请先开始监控'}, 409); return
            threading.Thread(target=scan_rooms, args=('manual',), daemon=True).start()
            self._json({'ok': True, 'running': True})
        elif path == '/api/clear_auto':
            removed = []
            with rooms_lock:
                for rid in [r for r, st in rooms.items() if st.get('auto')]:
                    st = rooms.pop(rid)
                    st['stop'].set()
                    removed.append(rid)
            log('清空自动筛选的直播间：%d 个' % len(removed))
            save_rooms()
            broadcast_state()
            self._json({'ok': True, 'removed': len(removed)})
        elif path == '/api/cookie':
            if os.environ.get('ALLOW_COOKIE_UPDATE') != '1':
                self._json({'ok': False, 'msg': '默认禁止网页提交 Cookie；仅在本机回环地址或可信 HTTPS 部署后启用'}, 403); return
            val = (qs.get('value', [''])[0] or '').strip()
            if not val and body:
                txt = body.decode('utf-8', 'ignore').strip()
                # 支持 JSON {"cookie": "..."} 或直接纯文本
                if txt.startswith('{'):
                    try:
                        val = (json.loads(txt).get('cookie') or '').strip()
                    except Exception:
                        val = ''
                else:
                    val = txt
            if not val:
                self._json({'ok': False, 'msg': 'Cookie 不能为空'}, 400); return
            cs = save_cookie(val)
            log('已更新 Cookie（%s）' % (cs.get('expire_text') or '无 sid_guard'))
            if MONITOR_ENABLED: restart_all_rooms()
            broadcast_state()
            self._json({'ok': True, 'cookie': cs})
        elif path == '/api/add':
            if not MONITOR_ENABLED:
                self._json({'ok': False, 'msg': '请先开始监控'}, 409); return
            raw = (qs.get('url', [''])[0] or '').strip()
            rid, state = add_room(raw)
            if state == 'full':
                self._json({'ok': False, 'msg': '已达总监控上限 %d，请先移除一个直播间或调整上限' % monitor_limit()}, 409); return
            if not rid:
                self._json({'ok': False, 'msg': '无法识别，请粘分享链接或房间号'}, 400); return
            if state == 'blocked':
                self._json({'ok': False, 'msg': '直播间已被拉黑，请先在黑名单中解除'}, 409); return
            if state == 'dup':
                self._json({'ok': True, 'room': rid, 'msg': '已在监控列表', 'dup': True})
                return
            save_rooms()
            self._json({'ok': True, 'room': rid})
        elif path == '/api/favorites/set':
            rid = (qs.get('room', [''])[0] or '').strip()
            val = qs.get('enabled', [''])[0]
            if val not in ('0', '1'):
                self._json({'ok': False, 'msg': '收藏参数错误'}, 400); return
            try:
                result = set_favorite(rid, val == '1')
            except OSError:
                self._json({'ok': False, 'msg': '收藏保存失败'}, 500); return
            if result is None:
                self._json({'ok': False, 'msg': '直播间已不在监控列表，请刷新'}, 404); return
            self._json(dict(result, ok=True))
        elif path == '/api/favorites/remove':
            try:
                removed = remove_favorite((qs.get('id', [''])[0] or '').strip())
            except OSError:
                self._json({'ok': False, 'msg': '收藏保存失败'}, 500); return
            self._json({'ok': True, 'removed': removed})
        elif path == '/api/blacklist/add':
            rid = (qs.get('room', [''])[0] or '').strip()
            try:
                result = blacklist_room(rid)
            except OSError:
                self._json({'ok': False, 'msg': '黑名单保存失败，未移除直播间'}, 500); return
            if result is None:
                self._json({'ok': False, 'msg': '直播间已不在监控列表，请刷新'}, 404); return
            entry, removed = result
            self._json({'ok': True, 'entry': entry, 'removed': removed})
        elif path == '/api/blacklist/remove':
            try:
                removed = unblock_room((qs.get('id', [''])[0] or '').strip())
            except OSError:
                self._json({'ok': False, 'msg': '黑名单保存失败'}, 500); return
            self._json({'ok': True, 'removed': removed})
        elif path == '/api/remove':
            rid = (qs.get('room', [''])[0] or '').strip()
            with rooms_lock:
                st = rooms.pop(rid, None)
            if st:
                st['stop'].set()
                log('移除直播间 %s' % rid)
                broadcast_state()
                save_rooms()
            self._json({'ok': True})
        elif path == '/api/clear':
            with rooms_lock:
                for st in rooms.values():
                    st['stop'].set()
                rooms.clear()
            log('清空全部直播间')
            broadcast_state()
            save_rooms()
            self._json({'ok': True})
        else:
            self.send_response(404); self.end_headers()


import ssl  # noqa: E402

class Server(ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True


if __name__ == '__main__':
    if len(ADMIN_PASSWORD) < 12:
        raise SystemExit('请设置至少12字符的 ADMIN_PASSWORD')
    print('=' * 46)
    print(' 福袋倒计时·自动嗅探  多直播间版  [v8-AB]')
    print(' 本机打开: http://127.0.0.1:%d' % PORT)
    print(' 签名: abogus(纯query)  Cookie: %s' %
          ('已设置' if DOUYIN_COOKIE else '未设(仅普通福袋)'))
    print('=' * 46, flush=True)
    load_blacklist()
    load_favorites()
    load_scan_cfg()
    touch_client()
    with Server(('0.0.0.0', PORT), Handler) as httpd:
        threading.Thread(target=load_rooms, daemon=True).start()
        threading.Thread(target=scan_loop, daemon=True).start()
        httpd.serve_forever()
