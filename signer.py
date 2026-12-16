#!/usr/bin/env python3
# coding: utf-8
"""签名工具：用 Node 子进程执行抖音 JS 签名，避免 execjs/py_mini_racer 依赖。"""
import json
import os
import subprocess

BASE = os.path.dirname(os.path.abspath(__file__))

# 通用 Node 执行器：把 JS 文件和调用参数交给一个内联脚本执行
_RUNNER = r"""
const fs = require('fs');
const path = require('path');
const [file, fn, argJson] = process.argv.slice(2);
const code = fs.readFileSync(file, 'utf8');
const sandbox = { module: { exports: {} }, exports: {}, console, require, __dirname: path.dirname(file), Buffer, process };
// 用 Function 在近似全局作用域执行，兼容抖音 JS 里直接声明函数的方式
const factory = new Function('module', 'exports', 'console', 'require', '__dirname', 'Buffer', 'process', code + '\n;return typeof ' + fn + '!=="undefined"? ' + fn + ' : (module.exports.' + fn + '||exports.' + fn + ');');
let fnRef;
try { fnRef = factory(sandbox.module, sandbox.exports, console, require, sandbox.__dirname, Buffer, process); }
catch (e) { console.error('EVAL_ERR:' + e.message); process.exit(2); }
if (typeof fnRef !== 'function') { console.error('NO_FN:' + fn); process.exit(3); }
const args = JSON.parse(argJson);
try {
  const r = fnRef.apply(null, args);
  process.stdout.write(typeof r === 'string' ? r : JSON.stringify(r));
} catch (e) { console.error('CALL_ERR:' + e.message); process.exit(4); }
"""


def _node_call(js_file, fn, args):
    # 脚本写到 /tmp，避免 /app 只读挂载时无法写入（Errno 30）
    import tempfile
    script = os.path.join(tempfile.gettempdir(), '_runner.js')
    try:
        ok = os.path.exists(script) and open(script, encoding='utf-8').read() == _RUNNER
    except OSError:
        ok = False
    if not ok:
        with open(script, 'w', encoding='utf-8') as f:
            f.write(_RUNNER)
    cmd = ['node', script, os.path.join(BASE, js_file), fn, json.dumps(args, ensure_ascii=False)]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
    if r.returncode != 0:
        raise RuntimeError(f'node签名失败 {js_file}:{fn}: {r.stderr.strip()}')
    return r.stdout.strip()


def get_signature(wss_url):
    """Webcast WebSocket 的 signature 参数 (sign.js -> get_sign(md5_param))。
    md5_param 由 liveMan.generateSignature 计算后传入；这里接受已算好的 md5。"""
    raise NotImplementedError


def get_sign_from_md5(md5_param):
    """sign.js get_sign(md5) -> X-Bogus/signature"""
    return _node_call('sign.js', 'get_sign', [md5_param])


# abogus 默认环境 UA —— 发 lottery_info 请求时必须使用同一 UA，否则返回空 body
DEFAULT_AB_UA = ('Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                 'AppleWebKit/537.36 (KHTML, like Gecko) '
                 'Chrome/150.0.0.0 Safari/537.36')


def get_a_bogus(query, user_agent=None):
    """用 abogus(零依赖 ESM) 对纯 query 串生成 a_bogus 签名。
    query 必须是 URL 中 ? 之后、不含 a_bogus 的参数串；
    签名 UA 与发请求的 UA 必须一致。"""
    ua = user_agent or DEFAULT_AB_UA
    r = subprocess.run(
        ['node', os.path.join(BASE, 'ab_sign.mjs'), query, ua],
        capture_output=True, text=True, timeout=20)
    if r.returncode != 0:
        raise RuntimeError('abogus签名失败: ' + r.stderr.strip())
    return r.stdout.strip()
