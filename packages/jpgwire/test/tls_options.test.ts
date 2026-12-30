import { describe, expect, test } from 'vitest';
import { makeTlsOptions, type PgWireConnectionOptions } from '../src/util.js';

const config: PgWireConnectionOptions = {
  id: 'test',
  tag: 'test',
  hostname: 'db.example.test',
  port: 5432,
  database: 'test',
  username: 'test',
  password: 'test',
  sslmode: 'verify-ca',
  cacert: 'fixture-ca',
  tls_servername: undefined,
  client_certificate: 'fixture-cert',
  client_private_key: 'fixture-key',
  connect_timeout_ms: undefined
};

describe('makeTlsOptions', () => {
  test.each(['127.0.0.1', '2001:db8::1'])('omits SNI for IP literal %s in verify-ca mode', (hostname) => {
    const options = makeTlsOptions({ ...config, hostname });
    expect(options).toMatchObject({
      host: hostname,
      servername: undefined,
      ca: config.cacert,
      cert: config.client_certificate,
      key: config.client_private_key
    });
    expect(options && options.rejectUnauthorized).not.toBe(false);
  });

  test('preserves DNS SNI and CA verification in verify-ca mode', () => {
    const options = makeTlsOptions(config);
    expect(options).toMatchObject({ host: config.hostname, servername: config.hostname, ca: config.cacert });
    expect(options && options.rejectUnauthorized).not.toBe(false);
    expect(options && options.checkServerIdentity).toBeTypeOf('function');
  });

  test('requires a CA in verify-ca mode', () => {
    expect(() => makeTlsOptions({ ...config, cacert: undefined })).toThrow('cacert required for verify-ca');
  });

  test('preserves an explicit TLS server name and hostname verification in verify-full mode', () => {
    const options = makeTlsOptions({
      ...config,
      sslmode: 'verify-full',
      hostname: '127.0.0.1',
      tls_servername: 'db.example.test'
    });
    expect(options).toMatchObject({ host: '127.0.0.1', servername: 'db.example.test', ca: config.cacert });
    expect(options && options.checkServerIdentity).toBeUndefined();
  });
});
