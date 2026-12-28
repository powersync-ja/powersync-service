import { describe, expect } from 'vitest';
import {
  CompatibilityContext,
  CompatibilityEdition,
  generateSqlFunctions,
  cast as jsCast,
  SqlFunction,
  SqliteValue
} from '../../src/index.js';
import { CastExpression } from '../../src/sync_plan/expression.js';
import { evaluateWithRustTest } from './util.js';

const compatibilityFunctions = generateSqlFunctions(CompatibilityContext.FULL_BACKWARDS_COMPATIBILITY);
const fn = compatibilityFunctions.callable;

const functionTest = evaluateWithRustTest.extend('functions', ({ rustEvaluator }) => {
  return {
    generateFunction(
      name: keyof typeof fn | '->' | '->>',
      context = CompatibilityContext.FULL_BACKWARDS_COMPATIBILITY
    ) {
      const { callable, operatorJsonExtractJson, operatorJsonExtractSql } = generateSqlFunctions(context);

      let jsImpl: SqlFunction['call'];
      switch (name) {
        case '->':
          jsImpl = operatorJsonExtractJson.call.bind(operatorJsonExtractJson);
          break;
        case '->>':
          jsImpl = operatorJsonExtractSql.call.bind(operatorJsonExtractSql);
          break;
        default:
          jsImpl = callable[name];
      }

      return function (...args: SqliteValue[]): SqliteValue {
        const namedArgs: [string, SqliteValue][] = args.map((e, i) => [i.toString(), e]);

        const rust = rustEvaluator.evaluate(
          {
            type: 'function',
            function: name,
            parameters: namedArgs.map(([name, _]) => ({ type: 'data', source: { column: name } }))
          },
          Object.fromEntries(namedArgs),
          context
        );
        const js = jsImpl(...args);

        expect(rust).toStrictEqual(js);
        return js;
      };
    },
    cast(source: SqliteValue, target: CastExpression<never>['cast_as']) {
      const rust = rustEvaluator.evaluate(
        {
          type: 'cast',
          operand: { type: 'data', source: { column: 'source' } },
          cast_as: target
        },
        { source }
      );
      const js = jsCast(source, target);

      expect(rust).toStrictEqual(js);
      return js;
    }
  };
});

describe('SQL functions', () => {
  functionTest('json extract', ({ functions }) => {
    const json_extract = functions.generateFunction('json_extract');
    expect(json_extract(JSON.stringify({ foo: 'bar' }), '$.foo')).toEqual('bar');
    expect(json_extract(JSON.stringify({ foo: 42 }), '$.foo')).toEqual(42n);
    expect(json_extract(JSON.stringify({ foo: true }), '$.foo')).toEqual(1n);
    expect(json_extract(`{"foo": 42.0}`, '$.foo')).toEqual(42.0);
    expect(json_extract(JSON.stringify({ foo: 42 }), '$.bar.baz')).toEqual(null);
    expect(json_extract(JSON.stringify({ foo: 42 }), '$')).toEqual('{"foo":42}');
    expect(json_extract(`{"foo": 42.0}`, '$')).toEqual('{"foo":42.0}');
    expect(json_extract(`{"foo": true}`, '$')).toEqual('{"foo":true}');
    // SQLite gives null instead of 'null'. We should match that, but it's a breaking change.
    expect(json_extract(`{"foo": null}`, '$.foo')).toEqual('null');
    // Matches SQLite
    expect(json_extract(`{}`, '$.foo')).toBeNull();

    // Array index out of bounds
    expect(json_extract(`[1,2]`, '$.1')).toEqual(2n);
    expect(json_extract(`[1,2]`, '$.5')).toBeNull();

    // A null value ends the path
    expect(json_extract(`{"a": null}`, '$.a.b')).toEqual('null');
    expect(json_extract(`{"a": null}`, '$.b.c')).toBeNull();

    // A null document is always null
    expect(json_extract(`null`, '$')).toBeNull();
    expect(json_extract(`null`, '$.a')).toBeNull();
  });

  functionTest('->>', ({ functions }) => {
    const extract = functions.generateFunction('->>');

    expect(extract(JSON.stringify({ foo: 'bar' }), '$.foo')).toEqual('bar');
    expect(extract(JSON.stringify({ foo: 42 }), '$.foo')).toEqual(42n);
    expect(extract(`{"foo": 42.0}`, '$.foo')).toEqual(42.0);
    expect(extract(JSON.stringify({ foo: 'bar' }), 'foo')).toEqual('bar');
    expect(extract(JSON.stringify({ foo: 42 }), 'foo')).toEqual(42n);
    expect(extract(`{"foo": 42.0}`, 'foo')).toEqual(42.0);
    expect(extract(`{"foo": 42.0}`, '$')).toEqual(`{"foo":42.0}`);
    expect(extract(`{"foo": true}`, '$.foo')).toEqual(1n);
    // SQLite gives null instead of 'null'. We should match that, but it's a breaking change.
    expect(extract(`{"foo": null}`, '$.foo')).toEqual('null');
    // Matches SQLite
    expect(extract(`{}`, '$.foo')).toBeNull();

    expect(extract(`[1,2]`, '$.5')).toBeNull();
    expect(extract(`{"a": null}`, '$.a.b')).toEqual('null');
    expect(extract(`null`, '$')).toBeNull();
  });

  functionTest('->', ({ functions }) => {
    const extract = functions.generateFunction('->');

    expect(extract(JSON.stringify({ foo: 'bar' }), '$.foo')).toEqual('"bar"');
    expect(extract(JSON.stringify({ foo: 42 }), '$.foo')).toEqual('42');
    expect(extract(`{"foo": 42.0}`, '$.foo')).toEqual('42.0');
    expect(extract(JSON.stringify({ foo: 'bar' }), 'foo')).toEqual('"bar"');
    expect(extract(JSON.stringify({ foo: 42 }), 'foo')).toEqual('42');
    expect(extract(JSON.stringify({ foo: 42 }), 'bar')).toBeNull();
    expect(extract(`{"foo": 42.0}`, 'foo')).toEqual('42.0');
    expect(extract(`{"foo": 42.0}`, '$')).toEqual(`{"foo":42.0}`);
    expect(extract(`{"foo": true}`, '$.foo')).toEqual('true');
    // SQLite gives 'null' instead of null. We should match that, but it's a breaking change.
    expect(extract(`{"foo": null}`, '$.foo')).toBeNull();
    // Matches SQLite
    expect(extract(`{}`, '$.foo')).toBeNull();

    expect(extract(`[1,2]`, '$.5')).toBeNull();
    expect(extract(`{"a": null}`, '$.a.b')).toBeNull();
    expect(extract(`null`, '$')).toBeNull();

    // Objects are serialized in the key order of JavaScript objects
    expect(extract(`{"b":1,"a":2}`, '$')).toEqual('{"b":1,"a":2}');
    expect(extract(`{"b":1,"1":2,"0":3}`, '$')).toEqual('{"0":3,"1":2,"b":1}');
  });

  functionTest('fixed json extract', ({ functions }) => {
    const context = new CompatibilityContext({ edition: CompatibilityEdition.SYNC_STREAMS });
    const json_extract = functions.generateFunction('json_extract', context);
    const extractJson = functions.generateFunction('->', context);
    const extractSql = functions.generateFunction('->>', context);

    expect(json_extract(`{"foo": null}`, '$.foo')).toBeNull();
    expect(extractSql(`{"foo": null}`, '$.foo')).toBeNull();

    expect(extractJson(`{"foo": null}`, '$.foo')).toStrictEqual('null');
    expect(extractJson(`{"foo": null}`, '$.bar')).toBeNull();

    // A null value ends the path
    expect(json_extract(`{"a": null}`, '$.a.b')).toBeNull();
    expect(extractSql(`{"a": null}`, '$.a.b')).toBeNull();
    expect(extractJson(`{"a": null}`, '$.a.b')).toStrictEqual('null');
    expect(extractJson(`{"a": null}`, '$.b.c')).toBeNull();

    // A null document is always null
    expect(json_extract(`null`, '$')).toBeNull();
    expect(extractSql(`null`, '$')).toBeNull();
    expect(extractJson(`null`, '$')).toBeNull();

    // Array index out of bounds
    expect(json_extract(`[1,2]`, '$.5')).toBeNull();
    expect(extractJson(`[1,2]`, '$.5')).toBeNull();
  });

  functionTest('json_array_length', ({ functions }) => {
    const json_array_length = functions.generateFunction('json_array_length');

    expect(json_array_length(`[1,2,3,4]`)).toEqual(4n);
    expect(json_array_length(`[1,2,3,4]`, '$')).toEqual(4n);
    expect(json_array_length(`[1,2,3,4]`, '$.a')).toEqual(null);
    expect(json_array_length(`{"a":[1,2,3,4]}`, '$.a')).toEqual(4n);
    expect(json_array_length(`{"a":5}`, '$.a')).toEqual(0n);
    expect(json_array_length(`{"a":"[1,2,3,4]"}`, '$.a')).toEqual(4n);
    expect(json_array_length(`{"a":[1,2,3,4]}`)).toEqual(0n);

    expect(json_array_length(`{}`)).toEqual(0n);
    expect(json_array_length(null)).toEqual(null);
    expect(json_array_length('null')).toEqual(0n);
    expect(json_array_length('null', '$.a')).toEqual(null);

    // Path resolving to null: json_extract returns 'null' in legacy mode, NULL otherwise.
    expect(json_array_length('{"a":null}', '$.a')).toEqual(0n);

    const fixed = functions.generateFunction(
      'json_array_length',
      new CompatibilityContext({ edition: CompatibilityEdition.SYNC_STREAMS })
    );
    expect(fixed('{"a":null}', '$.a')).toEqual(null);
  });

  functionTest('json_keys', ({ functions }) => {
    const json_keys = functions.generateFunction('json_keys');

    expect(json_keys(`{"a": 1, "b": "2", "0": "test", "c": {"d": "e"}}`)).toEqual(`["0","a","b","c"]`);
    expect(json_keys(`{}`)).toEqual(`[]`);
    expect(json_keys(`{"b":1,"a":2}`)).toEqual(`["b","a"]`);
    expect(json_keys(null)).toEqual(null);
    expect(json_keys()).toEqual(null);
    expect(() => json_keys(`{"a": 1, "a": 2}`)).toThrow();
    expect(() => json_keys(`[1,2,3]`)).toThrow();
    expect(() => json_keys(3)).toThrow();
  });

  functionTest('json_valid', ({ functions }) => {
    const json_valid = functions.generateFunction('json_valid');
    expect(json_valid(`{"a": 1, "b": "2", "0": "test", "c": {"d": "e"}}`)).toEqual(1n);
    expect(json_valid(`{}`)).toEqual(1n);
    expect(json_valid(null)).toEqual(0n);
    expect(json_valid()).toEqual(0n);
    expect(fn.json_valid(`{"a": 1, "a": 2}`)).toEqual(0n); // TODO: Rust accepts duplicate keys
    expect(json_valid(`[1,2,3]`)).toEqual(1n);
    expect(json_valid(3)).toEqual(1n);
    expect(json_valid('test')).toEqual(0n);
    expect(json_valid('"test"')).toEqual(1n);
    expect(json_valid('true')).toEqual(1n);
    expect(json_valid('TRUE')).toEqual(0n);
  });

  functionTest('typeof', ({ functions }) => {
    const typeofImpl = functions.generateFunction('typeof');
    expect(typeofImpl(null)).toEqual('null');
    expect(typeofImpl('test')).toEqual('text');
    expect(typeofImpl('')).toEqual('text');
    expect(typeofImpl(1n)).toEqual('integer');
    expect(typeofImpl(1)).toEqual('real');
    expect(typeofImpl(1.5)).toEqual('real');
    expect(typeofImpl(Uint8Array.of(1, 2, 3))).toEqual('blob');
  });

  functionTest('length', ({ functions }) => {
    const length = functions.generateFunction('length');
    expect(length(null)).toEqual(null);
    expect(length('abc')).toEqual(3n);
    expect(length(123n)).toEqual(3n);
    expect(length(123.4)).toEqual(5n);
    expect(length(Uint8Array.of(1, 2, 3))).toEqual(3n);
  });

  functionTest('hex', ({ functions }) => {
    const hex = functions.generateFunction('hex');
    expect(hex(null)).toEqual('');
    expect(hex('abC')).toEqual('616243');
    expect(hex(Uint8Array.of(0x61, 0x62, 0x43))).toEqual('616243');
    expect(hex(123n)).toEqual('313233');
    expect(hex(123.4)).toEqual('3132332E34');
  });

  functionTest('base64', ({ functions }) => {
    const base64 = functions.generateFunction('base64');
    expect(base64(null)).toEqual('');
    expect(base64('abc')).toEqual('YWJj');
    expect(base64(Uint8Array.of(0x61, 0x62, 0x63))).toEqual('YWJj');
    expect(base64(123n)).toEqual('MTIz');
    expect(base64(123.4)).toEqual('MTIzLjQ=');
  });

  functionTest('uuid_blob', ({ functions }) => {
    const uuid_blob = functions.generateFunction('uuid_blob');
    const base64 = functions.generateFunction('base64');

    expect(uuid_blob(null)).toEqual(null);
    expect(uuid_blob('550e8400-e29b-41d4-a716-446655440000')).toEqual(
      new Uint8Array([85, 14, 132, 0, 226, 155, 65, 212, 167, 22, 68, 102, 85, 68, 0, 0])
    );
    expect(uuid_blob('877b8be2-5a63-48e9-8ece-5e45b1d4f4ae')).toEqual(
      new Uint8Array([135, 123, 139, 226, 90, 99, 72, 233, 142, 206, 94, 69, 177, 212, 244, 174])
    );
    expect(() => uuid_blob('non-uuid')).toThrowError();

    // Combine with base64
    const blob = uuid_blob('550e8400-e29b-41d4-a716-446655440000');
    expect(base64(blob)).toEqual('VQ6EAOKbQdSnFkRmVUQAAA==');
  });

  functionTest('ifnull', ({ functions }) => {
    const ifnull = functions.generateFunction('ifnull');
    expect(ifnull(null, null)).toEqual(null);
    expect(ifnull('test', null)).toEqual('test');
    expect(ifnull(null, 'test')).toEqual('test');
    expect(ifnull('test1', 'test2')).toEqual('test1');
  });

  functionTest('iif', ({ functions }) => {
    const iif = functions.generateFunction('iif');
    expect(iif(null, 1, 2)).toEqual(2);
    expect(iif(0, 1, 2)).toEqual(2);
    expect(iif(1, 'first', 'second')).toEqual('first');
    expect(iif(0.1, 'is_true', 'is_false')).toEqual('is_true');
    expect(iif('a', 'is_true', 'is_false')).toEqual('is_false');
    expect(iif(0n, 'is_true', 'is_false')).toEqual('is_false');
    expect(iif(2n, 'is_true', 'is_false')).toEqual('is_true');
    expect(iif(new Uint8Array([]), 'is_true', 'is_false')).toEqual('is_false');
    expect(iif(Uint8Array.of(0x61, 0x62, 0x43), 'is_true', 'is_false')).toEqual('is_false');
  });

  functionTest('upper', ({ functions }) => {
    const upper = functions.generateFunction('upper');
    expect(upper(null)).toEqual(null);
    expect(upper('abc')).toEqual('ABC');
    expect(upper(123n)).toEqual('123');
    expect(upper(3e60)).toEqual('3E+60');
    expect(upper(Uint8Array.of(0x61, 0x62, 0x43))).toEqual('ABC');
  });

  functionTest('lower', ({ functions }) => {
    const lower = functions.generateFunction('lower');
    expect(lower(null)).toEqual(null);
    expect(lower('ABC')).toEqual('abc');
    expect(lower(123n)).toEqual('123');
    expect(lower(3e60)).toEqual('3e+60');
    expect(lower(Uint8Array.of(0x61, 0x62, 0x43))).toEqual('abc');

    expect(lower('ΟΣ')).toEqual('ος');
    expect(lower('ΣΟ')).toEqual('σο');
  });

  functionTest('substring', ({ functions }) => {
    const substring = functions.generateFunction('substring');

    expect(substring(null, 1, 2)).toEqual(null);
    expect(substring('abc', null, null)).toEqual(null);
    expect(substring('abcde', 2, 3)).toEqual('bcd');
    expect(substring('abcde', 2)).toEqual('bcde');
    expect(substring('abcde', 2, null)).toEqual(null);
    expect(substring('abcde', 0, 1)).toEqual('');
    expect(substring('abcde', 0, 2)).toEqual('a');
    expect(substring('abcde', 1, 2)).toEqual('ab');
    expect(substring('abcde', -2)).toEqual('de');
    expect(substring('abcde', -2, 1)).toEqual('d');
    expect(substring('abcde', 6, -5)).toEqual('abcde');
    expect(substring('abcde', 5, -2)).toEqual('cd');
    expect(substring('2023-06-28 14:12:00.999Z', 1, 10)).toEqual('2023-06-28');
  });

  functionTest('cast', ({ functions }) => {
    const cast = functions.cast;
    expect(cast(null, 'text')).toEqual(null);
    expect(cast(null, 'integer')).toEqual(null);
    expect(cast(null, 'numeric')).toEqual(null);
    expect(cast(null, 'real')).toEqual(null);
    expect(cast(null, 'blob')).toEqual(null);

    expect(cast(1n, 'text')).toEqual('1');
    expect(cast(1n, 'integer')).toEqual(1n);
    expect(cast(1n, 'numeric')).toEqual(1n);
    expect(cast(1n, 'real')).toEqual(1.0);
    // We differ from SQLite here
    expect(cast(1n, 'blob')).toEqual(Uint8Array.of(49));

    expect(cast(1.2, 'text')).toEqual('1.2');
    expect(cast(1.2, 'integer')).toEqual(1n);
    expect(cast(1.2, 'numeric')).toEqual(1.2);
    expect(cast(1.2, 'real')).toEqual(1.2);
    // We differ from SQLite here
    expect(cast(1.2, 'blob')).toEqual(Uint8Array.of(49, 46, 50));

    expect(cast('abc', 'text')).toEqual('abc');
    expect(cast('abc', 'integer')).toEqual(0n);
    expect(cast('abc', 'numeric')).toEqual(0n);
    expect(cast('abc', 'real')).toEqual(0.0);

    expect(cast('1.2abc', 'integer')).toEqual(1n);
    expect(cast('1.2abc', 'numeric')).toEqual(1.2);
    expect(cast('1.2abc', 'real')).toEqual(1.2);
    expect(cast('1.2e60abc', 'numeric')).toEqual(1.2e60);
    expect(cast(' 1e60abc', 'numeric')).toEqual(1e60);
    expect(cast('-12abc', 'integer')).toEqual(-12n);
    expect(cast('+12abc', 'integer')).toEqual(12n);
    expect(cast('-12.9abc', 'integer')).toEqual(-12n);
    expect(cast('-12.5abc', 'numeric')).toEqual(-12.5);
    expect(cast('-.5abc', 'numeric')).toEqual(-0.5);
    expect(cast('+1.2e2abc', 'numeric')).toEqual(120);
    expect(cast('-1.2e2abc', 'numeric')).toEqual(-120);

    // We differ from SQLite here
    expect(cast('abc', 'blob')).toEqual(Uint8Array.of(0x61, 0x62, 0x63));
  });

  functionTest('unixepoch', ({ functions }) => {
    const unixepoch = functions.generateFunction('unixepoch');

    // Differences from SQLite
    // These versions are not supported
    expect(unixepoch()).toEqual(null);
    expect(unixepoch('now')).toEqual(null);
    expect(unixepoch('2023-06-28 14:12', 'auto')).toEqual(null);

    // Same as SQLite
    expect(unixepoch('2023-06-28 14:12')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28 14:12:00')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28 14:12:00+00:00')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28 14:12:00Z')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28 14:12:00.999')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28 14:12:00.999Z')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28T14:12:00.999Z')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28T14:12:00+00:00')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28T14:12+00:00')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28T16:12+02:00')).toEqual(1687961520n);
    expect(unixepoch('2023-06-28T16:12+02')).toEqual(null);
    expect(unixepoch('2023-06-28')).toEqual(1687910400n);
    expect(unixepoch('0000-01-01T00:00')).toEqual(-62167219200n);
    expect(unixepoch('3000-01-01T00:00')).toEqual(32503680000n);
    expect(unixepoch('2023')).toEqual(-210691972800n);
    expect(unixepoch('2023.')).toEqual(-210691972800n);
    expect(unixepoch('2023.123')).toEqual(-210691962173n);
    expect(unixepoch(2023)).toEqual(-210691972800n);
    expect(unixepoch(2023n)).toEqual(-210691972800n);
    expect(unixepoch(2023.123)).toEqual(-210691962173n);
    expect(unixepoch(1687961520n, 'unixepoch')).toEqual(1687961520n);
    expect(unixepoch(1687961520, 'unixepoch')).toEqual(1687961520n);
    expect(unixepoch(1687961520.567, 'unixepoch')).toEqual(1687961520n);
    expect(unixepoch(1687961520.567, 'unixepoch', 'subsec')).toEqual(1687961520.567);
    expect(unixepoch(1687961520.567, 'unixepoch', 'subsecond')).toEqual(1687961520.567);

    expect(unixepoch('2023-06-28 14:12:00.999', 'subsec')).toEqual(1687961520.999);
    expect(unixepoch('2023-06-28 14:12:00.999', 'subsecond')).toEqual(1687961520.999);
    expect(unixepoch('2023-06-28 14:12:00.0', 'subsecond')).toEqual(1687961520.0);

    // Dates outside of the range supported by JavaScript
    expect(unixepoch(8640000000000n, 'unixepoch')).toEqual(8640000000000n);
    expect(unixepoch(-8640000000000n, 'unixepoch')).toEqual(-8640000000000n);
    expect(unixepoch(8640000000001n, 'unixepoch')).toEqual(null);
    expect(unixepoch(-8640000000001n, 'unixepoch')).toEqual(null);
  });

  functionTest('datetime', ({ functions }) => {
    const datetime = functions.generateFunction('datetime');

    // Differences from SQLite
    // These versions are not supported
    expect(datetime()).toEqual(null);
    expect(datetime('now')).toEqual(null);
    expect(datetime('2023-06-28 14:12', 'auto')).toEqual(null);

    // Same as SQLite
    expect(datetime('2023-06-28 14:12')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28 14:12:00')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28 14:12:00+00:00')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28 14:12:00Z')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28 14:12:00.999')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28 14:12:00.999Z')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28T14:12:00.999Z')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28T14:12:00+00:00')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28T14:12+00:00')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28T16:12+02:00')).toEqual('2023-06-28 14:12:00');
    expect(datetime('2023-06-28T16:12+02')).toEqual(null);
    expect(datetime('2023-06-28')).toEqual('2023-06-28 00:00:00');
    expect(datetime('0000-01-01T00:00')).toEqual('0000-01-01 00:00:00');
    expect(datetime('3000-01-01T00:00')).toEqual('3000-01-01 00:00:00');
    expect(datetime('2023')).toEqual('-4707-06-08 12:00:00');
    expect(datetime('2023.')).toEqual('-4707-06-08 12:00:00');
    expect(datetime('2023.123')).toEqual('-4707-06-08 14:57:07');
    expect(datetime(2023)).toEqual('-4707-06-08 12:00:00');
    expect(datetime(2023n)).toEqual('-4707-06-08 12:00:00');
    expect(datetime(2023.123)).toEqual('-4707-06-08 14:57:07');
    expect(datetime(1687961520n, 'unixepoch')).toEqual('2023-06-28 14:12:00');
    expect(datetime(1687961520, 'unixepoch')).toEqual('2023-06-28 14:12:00');
    expect(datetime(1687961520.567, 'unixepoch')).toEqual('2023-06-28 14:12:00');
    expect(datetime(1687961520.567, 'unixepoch', 'subsec')).toEqual('2023-06-28 14:12:00.567');
    expect(datetime(1687961520.567, 'unixepoch', 'subsecond')).toEqual('2023-06-28 14:12:00.567');

    expect(datetime('2023-06-28 14:12:00.999', 'subsec')).toEqual('2023-06-28 14:12:00.999');
    expect(datetime('2023-06-28 14:12:00.999', 'subsecond')).toEqual('2023-06-28 14:12:00.999');
    expect(datetime('2023-06-28 14:12:00.0', 'subsecond')).toEqual('2023-06-28 14:12:00.000');

    expect(datetime(0n, 'unixepoch', null)).toEqual('1970-01-01 00:00:00');
    expect(datetime(1.999, 'unixepoch', null)).toEqual('1970-01-01 00:00:01');
    expect(datetime(1e13, 'unixepoch')).toEqual(null);
    expect(datetime('+999999-12-31T23:59:59-05:00')).toEqual(null);
  });

  functionTest('instr', ({ functions }) => {
    const instr = functions.generateFunction('instr');

    // Null handling - SQLite returns NULL when either argument is NULL
    expect(instr(null, null)).toEqual(null);
    expect(instr(null, 'a')).toEqual(null);
    expect(instr('abc', null)).toEqual(null);

    // Basic match - 1-indexed positions
    expect(instr('hello world', 'world')).toEqual(7n);
    expect(instr('hello world', 'hello')).toEqual(1n);
    expect(instr('hello world', 'o')).toEqual(5n);

    // No match returns 0
    expect(instr('hello world', 'xyz')).toEqual(0n);
    expect(instr('hello', 'HELLO')).toEqual(0n);

    // Match at very start (verifies 1-indexed, not 0)
    expect(instr('abc', 'a')).toEqual(1n);
    expect(instr('abc', 'ab')).toEqual(1n);
    expect(instr('abc', 'abc')).toEqual(1n);

    // Match at end
    expect(instr('abc', 'c')).toEqual(3n);
    expect(instr('abc', 'bc')).toEqual(2n);

    // Single character haystack and needle
    expect(instr('a', 'a')).toEqual(1n);
    expect(instr('a', 'b')).toEqual(0n);

    // Empty string behavior (matches SQLite: empty needle always found at position 1)
    expect(instr('abc', '')).toEqual(1n);
    expect(instr('', '')).toEqual(1n);
    expect(instr('', 'a')).toEqual(0n);

    // First occurrence only (returns position of first match)
    expect(instr('abcabc', 'b')).toEqual(2n);
    expect(instr('aaa', 'a')).toEqual(1n);

    // Case sensitivity
    expect(instr('Hello World', 'hello')).toEqual(0n);
    expect(instr('Hello World', 'Hello')).toEqual(1n);

    // Multi-character needle
    expect(instr('abcdef', 'cde')).toEqual(3n);
    expect(instr('abcdef', 'ef')).toEqual(5n);

    // Special characters and emojis
    expect(instr('foo|bar|baz', '|')).toEqual(4n);
    expect(instr('foo.bar', '.')).toEqual(4n);
    expect(instr('hello\nworld', '\n')).toEqual(6n);
    expect(instr('path/to/file', '/')).toEqual(5n);
    expect(instr('rofl 😂', '😂')).toEqual(6n);
    expect(instr('😂😂', '😂')).toEqual(1n);
    expect(instr('äb', 'b')).toEqual(2n);
    expect(instr('aäbä', 'bä')).toEqual(3n);

    // Numeric inputs (converted to string via toString)
    expect(instr(12345, '3')).toEqual(3n);
    expect(instr('12345', 3)).toEqual(3n);
    expect(instr(123, 123)).toEqual(1n);

    // Both BLOBs: byte-level search (1-indexed byte position)
    const enc = new TextEncoder();
    expect(instr(enc.encode('hello world'), enc.encode('world'))).toEqual(7n);
    expect(instr(enc.encode('hello world'), enc.encode('hello'))).toEqual(1n);
    expect(instr(enc.encode('hello world'), enc.encode('xyz'))).toEqual(0n);
    expect(instr(enc.encode('abc'), enc.encode('bc'))).toEqual(2n);
    expect(instr(new Uint8Array([0x00, 0xff, 0xab, 0xcd]), new Uint8Array([0xab, 0xcd]))).toEqual(3n);
    expect(instr(new Uint8Array([0x00, 0xff, 0xab]), new Uint8Array([0xcd]))).toEqual(0n);
    expect(instr(enc.encode('äb'), enc.encode('b'))).toEqual(3n);

    // Both BLOBs: empty needle found at position 1
    expect(instr(enc.encode('abc'), new Uint8Array([]))).toEqual(1n);
    expect(instr(new Uint8Array([]), new Uint8Array([]))).toEqual(1n);
    expect(instr(new Uint8Array([]), enc.encode('a'))).toEqual(0n);

    // Mixed BLOB/text: both coerced to text (matches SQLite behavior)
    expect(instr(enc.encode('hello world'), 'world')).toEqual(7n);
    expect(instr('hello world', enc.encode('world'))).toEqual(7n);
    expect(instr(enc.encode('abc'), 'xyz')).toEqual(0n);

    // NULL handling
    expect(instr(null, enc.encode('a'))).toEqual(null);
    expect(instr(enc.encode('a'), null)).toEqual(null);
  });

  functionTest('ST_AsGeoJSON', ({ functions }) => {
    const st_asgeojson = functions.generateFunction('st_asgeojson');

    expect(st_asgeojson(null)).toEqual(null);
    expect(st_asgeojson('0101000000029a081b9ede4340d7a3703d0a3f5ac0')).toEqual(
      '{"type":"Point","coordinates":[39.7392,-104.985]}'
    );
    expect(
      st_asgeojson(
        '01030000000100000005000000000000000000000000000000000000000000000000000000000000000000f03f000000000000f03f000000000000f03f000000000000f03f000000000000000000000000000000000000000000000000'
      )
    ).toEqual('{"type":"Polygon","coordinates":[[[0.0,0.0],[0.0,1.0],[1.0,1.0],[1.0,0.0],[0.0,0.0]]]}');
  });

  functionTest('ST_X', ({ functions }) => {
    const st_x = functions.generateFunction('st_x');

    expect(st_x(null)).toEqual(null);
    expect(st_x('0101000000029a081b9ede4340d7a3703d0a3f5ac0')).toEqual(39.7392);
    expect(
      st_x(
        '01030000000100000005000000000000000000000000000000000000000000000000000000000000000000f03f000000000000f03f000000000000f03f000000000000f03f000000000000000000000000000000000000000000000000'
      )
    ).toEqual(null);
  });

  functionTest('ST_Y', ({ functions }) => {
    const st_y = functions.generateFunction('st_y');
    expect(st_y(null)).toEqual(null);
    expect(st_y('0101000000029a081b9ede4340d7a3703d0a3f5ac0')).toEqual(-104.985);
  });

  functionTest('ST_AsText', ({ functions }) => {
    const st_astext = functions.generateFunction('st_astext');

    expect(st_astext(null)).toEqual(null);
    expect(st_astext('0101000000029a081b9ede4340d7a3703d0a3f5ac0')).toEqual('POINT(39.7392 -104.985)');
    expect(
      st_astext(
        `01030000000100000005000000000000000000000000000000000000000000000000000000000000000000F03F000000000000F03F000000000000F03F000000000000F03F000000000000000000000000000000000000000000000000`
      )
    ).toEqual('POLYGON((0 0,0 1,1 1,1 0,0 0))');
  });
});
