// Generate independent we-net/8 interop vectors with Node's crypto module.
// The generated RSA private key is public test data. Never use it in a server.
import { createCipheriv, createHash, generateKeyPairSync, publicEncrypt, randomBytes, sign } from 'node:crypto';
import { writeFileSync } from 'node:fs';

const join = (...parts) => Buffer.concat(parts);
const hex = bytes => bytes.toString('hex');
const hash = (...parts) => createHash('sha256').update(join(...parts)).digest();
function be(n, size) {
  const b = Buffer.alloc(size);
  if (size === 8) b.writeBigUInt64BE(BigInt(n));
  else b.writeUIntBE(n, 0, size);
  return b;
}
function seal(key, nonce, data, aad) {
  const aes = createCipheriv('aes-128-gcm', key, nonce);
  if (aad !== undefined) aes.setAAD(aad);
  return join(aes.update(data), aes.final(), aes.getAuthTag());
}
const header = kind => Buffer.from([0x57, 0x4e, 8, kind]);
const identity = generateKeyPairSync('ed25519');
const signingKey = identity.publicKey.export({ format: 'der', type: 'spki' }).subarray(-32);
const exchange = generateKeyPairSync('rsa', { modulusLength: 3072 });
const der = exchange.publicKey.export({ format: 'der', type: 'spki' });
const offer = join(header(1), Buffer.from([1, 1]), be(8192, 4), be(120000, 4), randomBytes(32), be(der.length, 2), der, signingKey);
const signature = sign(null, join(Buffer.from('we-net/8 hello'), offer), identity.privateKey);
const hello = join(offer, be(signature.length, 2), signature);
const clientKey = randomBytes(16), serverKey = randomBytes(16), nonce = randomBytes(12);
const req = join(header(2), publicEncrypt({ key: exchange.publicKey, oaepHash: 'sha256', oaepLabel: hash(hello) }, clientKey));
const ack = join(header(3), nonce, seal(clientKey, nonce, serverKey, join(hash(hello, req), header(3))));
const frame = join(Buffer.from([0x10, 0]), be(42, 8), be(18, 8), Buffer.from('hi'));
function records(direction) {
  return [0, 1, 2 ** 20 - 1, 2 ** 20, 2 ** 32].map(i => {
    const n = join(be(direction, 4), be(i, 8));
    return hex(seal(serverKey, n, frame));
  });
}
const vector = {
  pinned: hex(signingKey),
  testPrivateKey: hex(exchange.privateKey.export({ format: 'der', type: 'pkcs8' })),
  hello: hex(hello), req: hex(req), ack: hex(ack), clientKey: hex(clientKey), serverKey: hex(serverKey),
  frame: hex(frame), up: records(1), down: records(2),
};
writeFileSync(new URL('handshake-v8.json', import.meta.url), JSON.stringify(vector, null, 2) + '\n');
