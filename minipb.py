# -*- coding: utf-8 -*-
"""零依赖 protobuf wire 解析器：只解析福袋抓取所需的字段。"""
import struct


class Field:
    __slots__ = ('num', 'wire', 'val')

    def __init__(self, num, wire, val):
        self.num, self.wire, self.val = num, wire, val


def _varint(buf, pos):
    result = 0
    shift = 0
    n = len(buf)
    while pos < n and shift < 70:
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
    return result, pos


def parse_fields(buf):
    """把一段 protobuf 二进制解析成 Field 列表。"""
    fields = []
    pos = 0
    n = len(buf)
    while pos < n:
        tag, pos = _varint(buf, pos)
        num = tag >> 3
        wire = tag & 0x07
        if wire == 0:
            val, pos = _varint(buf, pos)
        elif wire == 1:
            val = buf[pos:pos + 8]
            pos += 8
        elif wire == 2:
            length, pos = _varint(buf, pos)
            val = buf[pos:pos + length]
            pos += length
        elif wire == 5:
            val = buf[pos:pos + 4]
            pos += 4
        else:
            break
        fields.append(Field(num, wire, val))
    return fields


def get(fields, num, default=None):
    for f in fields:
        if f.num == num:
            return f.val
    return default


def get_all(fields, num):
    return [f.val for f in fields if f.num == num]


def as_text(v):
    if v is None:
        return ''
    if isinstance(v, bytes):
        return v.decode('utf-8', 'ignore')
    return str(v)


def as_int(v, default=0):
    if v is None:
        return default
    if isinstance(v, int):
        return v
    # 64-bit wire 用小端 bytes
    if isinstance(v, bytes):
        return int.from_bytes(v, 'little', signed=False)
    return default


# ---- 针对抖音消息的结构化解析 ----
def parse_pushframe(buf):
    """PushFrame: log_id=2(varint), payload_type=7(string), payload=8(bytes)"""
    f = parse_fields(buf)
    return {
        'log_id': as_int(get(f, 2)),
        'payload_type': as_text(get(f, 7)),
        'payload': get(f, 8) or b'',
    }


def parse_response(buf):
    """Response: messages_list=1(repeated msg bytes), internal_ext=5(string), need_ack=9(bool)"""
    f = parse_fields(buf)
    msgs = []
    for raw in get_all(f, 1):
        mf = parse_fields(raw)
        msgs.append({
            'method': as_text(get(mf, 1)),
            'payload': get(mf, 2) or b'',
        })
    return {
        'messages': msgs,
        'internal_ext': as_text(get(f, 5)),
        'need_ack': bool(as_int(get(f, 9))),
    }


def parse_luckybox(buf):
    """LuckyBoxMessage: box_id=3, send_time=4, delay_time=5, title=7, box_status=16, meta=19(title_desc=1)"""
    f = parse_fields(buf)
    send = as_int(get(f, 4))
    if not send:
        return None
    if send > 10 ** 12:
        send = send / 1000.0
    delay = as_int(get(f, 5))
    title = as_text(get(f, 7))
    # meta.title_desc
    meta_raw = get(f, 19)
    if meta_raw and not title:
        try:
            title = as_text(get(parse_fields(meta_raw), 1))
        except Exception:
            pass
    return {
        'box_id': as_int(get(f, 3)),
        'send_time': send,
        'delay': delay,
        'win_at': send + delay,
        'title': title,
        'status': as_int(get(f, 16)),
    }


def build_ack(log_id, internal_ext):
    """构造 PushFrame(log_id=2, payload_type='ack'=7, payload=internal_ext=8)"""
    def varint(x):
        out = bytearray()
        while True:
            b = x & 0x7F
            x >>= 7
            if x:
                out.append(b | 0x80)
            else:
                out.append(b)
                return bytes(out)
    payload = internal_ext.encode('utf-8')
    parts = bytearray()
    parts += varint((2 << 3) | 0) + varint(log_id)          # field 2 varint
    parts += varint((7 << 3) | 2) + varint(len(b'ack')) + b'ack'  # field 7 string
    parts += varint((8 << 3) | 2) + varint(len(payload)) + payload  # field 8 bytes
    return bytes(parts)


def build_heartbeat():
    """PushFrame(payload_type='hb') 心跳 PING 帧"""
    def varint(x):
        out = bytearray()
        while True:
            b = x & 0x7F
            x >>= 7
            if x:
                out.append(b | 0x80)
            else:
                out.append(b)
                return bytes(out)
    hb = b'hb'
    parts = bytearray()
    parts += varint((7 << 3) | 2) + varint(len(hb)) + hb
    return bytes(parts)


def _norm_ts(v):
    """抖音时间戳：秒级/毫秒级都归一成秒。"""
    v = as_int(v)
    if not v:
        return 0
    if v > 10 ** 12:
        v = v / 1000.0
    return v


def parse_lottery_event(buf):
    """LotteryEventMessage / LotteryEventNewMessage（电商福袋/超级福袋）
       lottery_status=3, lottery_start_time=4, lottery_draw_time=5, lottery_current_time=6,
       award_name=18(New), prize_count=13"""
    f = parse_fields(buf)
    draw = _norm_ts(get(f, 5))
    if not draw:
        return None
    return {
        'box_id': as_int(get(f, 2)),
        'send_time': _norm_ts(get(f, 4)),
        'win_at': draw,
        'delay': max(0, int(draw - _norm_ts(get(f, 6) or get(f, 4)))),
        'title': as_text(get(f, 18)) or '超级福袋',
        'status': as_int(get(f, 3)),
        'kind': 'lottery',
    }


def parse_lottery_info_list(buf):
    """LotteryInfoList（可能嵌套在别的消息里）：activity_id=1, open_time=3, elastic_title=11"""
    f = parse_fields(buf)
    open_time = _norm_ts(get(f, 3))
    if not open_time:
        return None
    return {
        'box_id': 0,
        'send_time': 0,
        'win_at': open_time,
        'delay': 0,
        'title': as_text(get(f, 11)) or as_text(get(f, 5)) or '超级福袋',
        'status': as_int(get(f, 4)),
        'kind': 'lottery',
    }


def parse_fudai(method, payload):
    """统一入口：根据 method 解析任意一类福袋，返回标准化 info 或 None。"""
    m = method or ''
    try:
        if 'LuckyBoxMessage' in m and 'Temp' not in m:
            info = parse_luckybox(payload)
            if info:
                info = dict(info); info['kind'] = 'luckybox'
            return info
        if 'LotteryEventNewMessage' in m or 'LotteryEventMessage' in m:
            return parse_lottery_event(payload)
        if 'LotteryInfoList' in m:
            return parse_lottery_info_list(payload)
    except Exception:
        return None
    return None
