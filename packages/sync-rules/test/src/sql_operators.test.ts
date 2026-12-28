import { describe, expect, test } from 'vitest';
import { ColumnSqlParameterValue, evaluateOperator, SqliteValue } from '../../src/index.js';
import { BinaryOperator, SqlExpression } from '../../src/sync_plan/expression.js';
import { evaluateWithRustTest } from './util.js';

const operatorTest = evaluateWithRustTest.extend('evaluateOperator', ({ rustEvaluator }) => {
  function binary(operator: BinaryOperator): SqlExpression<ColumnSqlParameterValue> {
    return {
      type: 'binary',
      left: { type: 'data', source: { column: 'left' } },
      right: { type: 'data', source: { column: 'right' } },
      operator
    };
  }

  return (operator: string, left: SqliteValue, right: SqliteValue, skipJs: boolean = false) => {
    const js = skipJs ? undefined : evaluateOperator(operator, left, right);
    const negated: Record<string, BinaryOperator> = { 'IS NOT': 'is', '!=': '=' };
    let expression: SqlExpression<ColumnSqlParameterValue>;

    if (operator == 'IN') {
      expression = {
        type: 'function',
        function: 'ps_json_contains',
        parameters: [
          { type: 'data', source: { column: 'left' } },
          { type: 'data', source: { column: 'right' } }
        ]
      };
    } else if (operator in negated) {
      expression = {
        type: 'unary',
        operator: 'not',
        operand: binary(negated[operator])
      };
    } else {
      expression = binary(operator.toLowerCase() as BinaryOperator);
    }

    const rust = rustEvaluator.evaluate(expression, {
      left,
      right
    });

    if (skipJs) {
      return rust;
    } else {
      expect(rust).toStrictEqual(js);
      return js;
    }
  };
});

describe('SQL operators', () => {
  operatorTest('=', ({ evaluateOperator }) => {
    expect(evaluateOperator('=', 1, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('=', 1.1, 1n)).toStrictEqual(0n);
    expect(evaluateOperator('=', '1', 1n)).toStrictEqual(0n);
    expect(evaluateOperator('=', '', 0n)).toStrictEqual(0n);
    expect(evaluateOperator('=', 1, null)).toStrictEqual(null);
    expect(evaluateOperator('=', 0, null)).toStrictEqual(null);
    expect(evaluateOperator('=', null, '')).toStrictEqual(null);
    expect(evaluateOperator('=', null, null)).toStrictEqual(null);
  });

  operatorTest('!=', ({ evaluateOperator }) => {
    expect(evaluateOperator('!=', 1, 1n)).toStrictEqual(0n);
    expect(evaluateOperator('!=', 1.1, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('!=', '1', 1n)).toStrictEqual(1n);
    expect(evaluateOperator('!=', '', 0n)).toStrictEqual(1n);
    expect(evaluateOperator('!=', 1, null)).toStrictEqual(null);
    expect(evaluateOperator('!=', 0, null)).toStrictEqual(null);
    expect(evaluateOperator('!=', null, '')).toStrictEqual(null);
    expect(evaluateOperator('!=', null, null)).toStrictEqual(null);
  });

  operatorTest('IS', ({ evaluateOperator }) => {
    expect(evaluateOperator('IS', 1, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('IS', 1.1, 1n)).toStrictEqual(0n);
    expect(evaluateOperator('IS', '1', 1n)).toStrictEqual(0n);
    expect(evaluateOperator('IS', '', 0n)).toStrictEqual(0n);
    expect(evaluateOperator('IS', 1, null)).toStrictEqual(0n);
    expect(evaluateOperator('IS', 0, null)).toStrictEqual(0n);
    expect(evaluateOperator('IS', null, '')).toStrictEqual(0n);
    expect(evaluateOperator('IS', null, null)).toStrictEqual(1n);
  });

  operatorTest('IS NOT', ({ evaluateOperator }) => {
    expect(evaluateOperator('IS NOT', 1, 1n)).toStrictEqual(0n);
    expect(evaluateOperator('IS NOT', 1.1, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('IS NOT', '1', 1n)).toStrictEqual(1n);
    expect(evaluateOperator('IS NOT', '', 0n)).toStrictEqual(1n);
    expect(evaluateOperator('IS NOT', 1, null)).toStrictEqual(1n);
    expect(evaluateOperator('IS NOT', 0, null)).toStrictEqual(1n);
    expect(evaluateOperator('IS NOT', null, '')).toStrictEqual(1n);
    expect(evaluateOperator('IS NOT', null, null)).toStrictEqual(0n);
  });

  operatorTest('>', ({ evaluateOperator }) => {
    expect(evaluateOperator('>', 1, 1n)).toStrictEqual(0n);
    expect(evaluateOperator('>', 2, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('>', 2n, 1)).toStrictEqual(1n);
    expect(evaluateOperator('>', 'text', 1)).toStrictEqual(1n);
    expect(evaluateOperator('>', 1, 'text')).toStrictEqual(0n);
    expect(evaluateOperator('>', 1, null)).toStrictEqual(null);
    expect(evaluateOperator('>', null, null)).toStrictEqual(null);
  });

  operatorTest('>=', ({ evaluateOperator }) => {
    expect(evaluateOperator('>=', 1, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('>=', 2, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('>=', 2n, 1)).toStrictEqual(1n);
    expect(evaluateOperator('>=', 'text', 1)).toStrictEqual(1n);
    expect(evaluateOperator('>=', 1, 'text')).toStrictEqual(0n);
    expect(evaluateOperator('>=', 1, null)).toStrictEqual(null);
    expect(evaluateOperator('>=', null, null)).toStrictEqual(null);
  });

  operatorTest('<', ({ evaluateOperator }) => {
    expect(evaluateOperator('<', 1, 1n)).toStrictEqual(0n);
    expect(evaluateOperator('<', 1n, 2)).toStrictEqual(1n);
    expect(evaluateOperator('<', 1, 2n)).toStrictEqual(1n);
    expect(evaluateOperator('<', 'text', 1)).toStrictEqual(0n);
    expect(evaluateOperator('<', 1, 'text')).toStrictEqual(1n);
    expect(evaluateOperator('<', 1, null)).toStrictEqual(null);
    expect(evaluateOperator('<', null, null)).toStrictEqual(null);
  });

  operatorTest('<=', ({ evaluateOperator }) => {
    expect(evaluateOperator('<=', 1, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('<=', 1n, 2)).toStrictEqual(1n);
    expect(evaluateOperator('<=', 1, 2n)).toStrictEqual(1n);
    expect(evaluateOperator('<=', 'text', 1)).toStrictEqual(0n);
    expect(evaluateOperator('<=', 1, 'text')).toStrictEqual(1n);
    expect(evaluateOperator('<=', 1, null)).toStrictEqual(null);
    expect(evaluateOperator('<=', null, null)).toStrictEqual(null);
  });

  operatorTest('||', ({ evaluateOperator }) => {
    expect(evaluateOperator('||', 'test', null)).toStrictEqual(null);
    expect(evaluateOperator('||', 'a', 31n)).toStrictEqual('a31');
    expect(evaluateOperator('||', 3.1, 'a')).toStrictEqual('3.1a');
  });

  operatorTest('+', ({ evaluateOperator }) => {
    expect(evaluateOperator('+', 1n, null)).toStrictEqual(null);
    expect(evaluateOperator('+', 1n, 2)).toStrictEqual(3);
    expect(evaluateOperator('+', 1n, 2n)).toStrictEqual(3n);
    expect(evaluateOperator('+', 1, 2)).toStrictEqual(3);
    expect(evaluateOperator('+', 1n, '2')).toStrictEqual(3n);
    expect(evaluateOperator('+', 1n, '2.0')).toStrictEqual(3.0);

    // i64 overflow, should use floats (not implemented correctly in JS).
    expect(evaluateOperator('+', 9223372036854775807n, 1n, true)).toStrictEqual(9.223372036854776e18);
  });

  operatorTest('/', ({ evaluateOperator }) => {
    expect(evaluateOperator('/', 1n, null)).toStrictEqual(null);
    expect(evaluateOperator('/', 5n, 2)).toStrictEqual(2.5);
    expect(evaluateOperator('/', 5n, 2n)).toStrictEqual(2n);
    expect(evaluateOperator('/', 5, 2)).toStrictEqual(2.5);
    expect(evaluateOperator('/', 5n, '2')).toStrictEqual(2n);
    expect(evaluateOperator('/', 5n, '2.0')).toStrictEqual(2.5);
  });

  operatorTest('division by zero follows SQLite null semantics', ({ evaluateOperator }) => {
    expect(evaluateOperator('/', 5n, 0n)).toStrictEqual(null);
    expect(evaluateOperator('/', 5n, 0)).toStrictEqual(null);
    expect(evaluateOperator('/', 5, 0)).toStrictEqual(null);
    expect(evaluateOperator('/', -5n, '0')).toStrictEqual(null);
    expect(evaluateOperator('/', 0n, 0n)).toStrictEqual(null);
  });

  operatorTest('*', ({ evaluateOperator }) => {
    expect(evaluateOperator('*', 3n, null)).toStrictEqual(null);
    expect(evaluateOperator('*', 3n, 2)).toStrictEqual(6);
    expect(evaluateOperator('*', 3n, 2n)).toStrictEqual(6n);
    expect(evaluateOperator('*', 3, 2)).toStrictEqual(6);
    expect(evaluateOperator('*', 3n, '2')).toStrictEqual(6n);
    expect(evaluateOperator('*', 3n, '2.0')).toStrictEqual(6.0);
    expect(evaluateOperator('*', '3', '2.0')).toStrictEqual(6.0);
  });

  operatorTest('-', ({ evaluateOperator }) => {
    expect(evaluateOperator('-', 3n, null)).toStrictEqual(null);
    expect(evaluateOperator('-', 3n, 2)).toStrictEqual(1);
    expect(evaluateOperator('-', 3n, 2n)).toStrictEqual(1n);
    expect(evaluateOperator('-', 3, 2)).toStrictEqual(1);
    expect(evaluateOperator('-', 3n, '2')).toStrictEqual(1n);
    expect(evaluateOperator('-', 3n, '2.0')).toStrictEqual(1.0);
    expect(evaluateOperator('-', '3', '2.0')).toStrictEqual(1.0);
  });

  operatorTest('IN', ({ evaluateOperator }) => {
    expect(evaluateOperator('IN', 1n, '[1, 2]')).toStrictEqual(1n);
    expect(evaluateOperator('IN', 3n, '[1, 2]')).toStrictEqual(0n);
    expect(evaluateOperator('IN', 1.0, '[1, 2]')).toStrictEqual(1n);
    expect(evaluateOperator('IN', 2n, '[1.5, 2.0]')).toStrictEqual(1n);
    expect(evaluateOperator('IN', 'a', '["a", "b"]')).toStrictEqual(1n);
    expect(evaluateOperator('IN', '1', '[1]')).toStrictEqual(0n);
    expect(evaluateOperator('IN', 1n, '[true]')).toStrictEqual(1n);
    expect(evaluateOperator('IN', 0n, '[false]')).toStrictEqual(1n);
    expect(evaluateOperator('IN', '[1]', '[[1]]')).toStrictEqual(1n);
    expect(evaluateOperator('IN', 1n, '[null]')).toStrictEqual(0n);
    expect(evaluateOperator('IN', 1n, '[]')).toStrictEqual(0n);
    expect(evaluateOperator('IN', 9223372036854775807n, '[9223372036854775807]')).toStrictEqual(1n);
    expect(evaluateOperator('IN', 'a\n', '["a\\n"]')).toStrictEqual(1n);

    expect(evaluateOperator('IN', null, '[null]')).toStrictEqual(null);
    expect(evaluateOperator('IN', 1n, null)).toStrictEqual(null);
  });

  test('&&', () => {
    // The overlap operator can't be tested as a scalar expression, Sync Streams expand it to `json_each` joins.

    // null short-circuit
    expect(evaluateOperator('&&', null, '["foo"]')).toStrictEqual(null);
    expect(evaluateOperator('&&', '["foo"]', null)).toStrictEqual(null);

    // disjoint arrays
    expect(evaluateOperator('&&', '["bar"]', '["foo"]')).toStrictEqual(0n);
    expect(evaluateOperator('&&', '[]', '["foo"]')).toStrictEqual(0n);
    expect(evaluateOperator('&&', '["foo"]', '[]')).toStrictEqual(0n);

    // overlapping arrays
    expect(evaluateOperator('&&', '["foo"]', '["foo"]')).toStrictEqual(1n);
    expect(evaluateOperator('&&', '["bar","foo"]', '["foo"]')).toStrictEqual(1n);
    expect(evaluateOperator('&&', '["foo"]', '["bar","foo"]')).toStrictEqual(1n);

    // regression: index-like string on the left must not satisfy any right-hand array.
    // The previous implementation iterated indexes of the left array, so "0" would
    // overlap any non-empty right-hand array.
    expect(evaluateOperator('&&', '["0"]', '["foo"]')).toStrictEqual(0n);
    expect(evaluateOperator('&&', '["0","1"]', '["foo","bar"]')).toStrictEqual(0n);
    expect(evaluateOperator('&&', '["0"]', '["0"]')).toStrictEqual(1n);

    // numeric affinity: bigint on one side, number on the other should still match.
    expect(evaluateOperator('&&', '[1]', '[1]')).toStrictEqual(1n);
    expect(evaluateOperator('&&', '[1,2,3]', '[4,3]')).toStrictEqual(1n);
  });

  operatorTest('logical operators', ({ evaluateOperator }) => {
    expect(evaluateOperator('OR', null, 1n)).toStrictEqual(1n);
    expect(evaluateOperator('OR', 1n, null)).toStrictEqual(1n);
    expect(evaluateOperator('OR', null, 0n)).toStrictEqual(0n);
    expect(evaluateOperator('AND', null, 0n)).toStrictEqual(0n);
    expect(evaluateOperator('AND', 0n, null)).toStrictEqual(0n);
    expect(evaluateOperator('AND', null, 1n)).toStrictEqual(0n);
    expect(evaluateOperator('AND', 1n, 2n)).toStrictEqual(1n);
  });

  operatorTest('%', ({ evaluateOperator }) => {
    expect(evaluateOperator('%', 7n, 3n)).toStrictEqual(1n);
    expect(evaluateOperator('%', -7n, 3n)).toStrictEqual(-1n);
    expect(evaluateOperator('%', 7n, 0n)).toStrictEqual(null);
    expect(evaluateOperator('%', -9223372036854775808n, -1n)).toStrictEqual(0n);
    expect(evaluateOperator('%', 7n, null)).toStrictEqual(null);
  });

  operatorTest('<<', ({ evaluateOperator }) => {
    expect(evaluateOperator('<<', 1n, 3n)).toStrictEqual(8n);
    expect(evaluateOperator('<<', 1n, 63n)).toStrictEqual(-9223372036854775808n);
    expect(evaluateOperator('<<', 9223372036854775807n, 1n)).toStrictEqual(-2n);

    // Shifting by 64 or more bits
    expect(evaluateOperator('<<', 1n, 64n)).toStrictEqual(0n);
    expect(evaluateOperator('<<', -1n, 70n)).toStrictEqual(0n);

    // Negative amounts shift the other way
    expect(evaluateOperator('<<', 4n, -1n)).toStrictEqual(2n);
    expect(evaluateOperator('<<', 1n, -9223372036854775808n)).toStrictEqual(0n);
    expect(evaluateOperator('<<', -1n, -9223372036854775808n)).toStrictEqual(-1n);
  });

  operatorTest('>>', ({ evaluateOperator }) => {
    expect(evaluateOperator('>>', -8n, 1n)).toStrictEqual(-4n);

    // Shifting by 64 or more bits
    expect(evaluateOperator('>>', 5n, 70n)).toStrictEqual(0n);
    expect(evaluateOperator('>>', -5n, 70n)).toStrictEqual(-1n);

    // Negative amounts shift the other way
    expect(evaluateOperator('>>', -8n, -1n)).toStrictEqual(-16n);
    expect(evaluateOperator('>>', 1n, -9223372036854775808n)).toStrictEqual(0n);
  });

  operatorTest('&', ({ evaluateOperator }) => {
    expect(evaluateOperator('&', 12n, 10n)).toStrictEqual(8n);
    expect(evaluateOperator('&', -1n, 5n)).toStrictEqual(5n);
    expect(evaluateOperator('&', -9223372036854775808n, -1n)).toStrictEqual(-9223372036854775808n);

    // Operands are cast to integers
    expect(evaluateOperator('&', 7.9, '3')).toStrictEqual(3n);
    expect(evaluateOperator('&', 'abc', 1n)).toStrictEqual(0n);

    expect(evaluateOperator('&', null, 1n)).toStrictEqual(null);
    expect(evaluateOperator('&', 1n, null)).toStrictEqual(null);
  });

  operatorTest('|', ({ evaluateOperator }) => {
    expect(evaluateOperator('|', 12n, 10n)).toStrictEqual(14n);
    expect(evaluateOperator('|', -8n, 3n)).toStrictEqual(-5n);
    expect(evaluateOperator('|', 9223372036854775807n, -9223372036854775808n)).toStrictEqual(-1n);

    // Operands are cast to integers
    expect(evaluateOperator('|', 1.5, '2')).toStrictEqual(3n);

    expect(evaluateOperator('|', null, 1n)).toStrictEqual(null);
    expect(evaluateOperator('|', 1n, null)).toStrictEqual(null);
  });
});
