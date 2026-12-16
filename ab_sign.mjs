// abogus 签名入口：node ab_sign.mjs '<query>' '<ua>' -> 输出 a_bogus
import { abogus } from './abogus.mjs';
const query = process.argv[2] || '';
const ua = process.argv[3] || '';
const opts = ua ? { env: { userAgent: ua } } : {};
process.stdout.write(abogus(query, '', opts));
