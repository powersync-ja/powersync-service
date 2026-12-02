import * as jose from 'jose';
import * as joseV6 from 'jose-v6';
import { KeyObject } from 'node:crypto';

export const HS_ALGORITHMS = ['HS256', 'HS384', 'HS512'];
export const RSA_ALGORITHMS = ['RS256', 'RS384', 'RS512'];
export const EC_ALGORITHMS = ['ES256', 'ES384', 'ES512'];
export const OKP_ALGORITHMS = ['EdDSA'];
export const ML_DSA_ALGORITHMS = ['ML-DSA-87'];
export const SUPPORTED_ALGORITHMS = [
  ...HS_ALGORITHMS,
  ...RSA_ALGORITHMS,
  ...EC_ALGORITHMS,
  ...OKP_ALGORITHMS,
  ...ML_DSA_ALGORITHMS
];

type VerificationKey = KeyObject | joseV6.CryptoKey | Uint8Array;

export interface KeyOptions {
  /**
   * If configured, JWTs verified by this key must have one of these audiences
   * in the `aud` claim, instead of the default.
   */
  requiresAudience?: string[];

  /**
   * If configured, JWTs verified by this key can have a maximum lifetime up to
   * this value, instead of the default.
   */
  maxLifetimeSeconds?: number;
}

export class KeySpec {
  key: VerificationKey;
  source: jose.JWK;
  options: KeyOptions;

  static async importKey(key: jose.JWK, options?: KeyOptions): Promise<KeySpec> {
    // AKP (Algorithm Key Pair) is the RFC 9964 JWK type used for ML-DSA keys.
    if (key.kty === 'AKP') {
      if (key.alg == null || !ML_DSA_ALGORITHMS.includes(key.alg) || key.priv !== undefined) {
        throw new jose.errors.JOSENotSupported('Expected a supported public ML-DSA key');
      }
      return new KeySpec(key, await joseV6.importJWK(key), options);
    }
    return new KeySpec(key, await jose.importJWK<KeyObject>(key), options);
  }

  constructor(source: jose.JWK, key: VerificationKey, options?: KeyOptions) {
    this.source = source;
    this.key = key;
    this.options = options ?? {};
  }

  get kid(): string | undefined {
    return this.source.kid;
  }

  get description(): string {
    let details: string[] = [];
    details.push(`kid: ${this.kid ?? '*'}`);
    details.push(`kty: ${this.source.kty}`);
    if (this.source.alg != null) {
      details.push(`alg: ${this.source.alg}`);
    }
    if (this.options.requiresAudience != null) {
      details.push(`aud: ${this.options.requiresAudience.join(', ')}`);
    }

    return `<${details.filter((x) => x != null).join(', ')}>`;
  }

  matchesAlgorithm(jwtAlg: string): boolean {
    if (this.source.alg) {
      return jwtAlg === this.source.alg;
    } else if (this.source.kty === 'RSA') {
      return RSA_ALGORITHMS.includes(jwtAlg);
    } else if (this.source.kty === 'oct') {
      return HS_ALGORITHMS.includes(jwtAlg);
    } else if (this.source.kty === 'OKP') {
      return OKP_ALGORITHMS.includes(jwtAlg);
    } else if (this.source.kty === 'EC') {
      return EC_ALGORITHMS.includes(jwtAlg);
    }

    return false;
  }

  async isValidSignature(token: string): Promise<boolean> {
    try {
      if (this.source.kty === 'AKP') {
        await joseV6.compactVerify(token, this.key, { algorithms: ML_DSA_ALGORITHMS });
      } else {
        await jose.compactVerify(token, this.key);
      }
      return true;
    } catch (e) {
      if (e.code === 'ERR_JWS_SIGNATURE_VERIFICATION_FAILED') {
        return false;
      } else {
        // Token format error most likely
        throw e;
      }
    }
  }
}
