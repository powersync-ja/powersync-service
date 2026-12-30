import { ParameterLookupSource, ScopedParameterLookup, UnscopedParameterLookup } from '../../BucketParameterQuerier.js';
import { ParameterIndexLookupCreator } from '../../BucketSource.js';
import { HashMap, listEquality, StableHasher } from '../../compiler/equality.js';
import { HydrationState } from '../../HydrationState.js';
import { RequestParameters, SqliteParameterValue, SqliteValue } from '../../types.js';
import { isValidParameterValue } from '../../utils.js';
import {
  mapExternalDataToInstantiation,
  ScalarExpressionEngine,
  TableValuedFunction,
  TableValuedFunctionOutput
} from '../engine/scalar_expression_engine.js';
import { MapSourceVisitor, visitExpr } from '../expression_visitor.js';
import * as plan from '../plan.js';
import { StreamInput } from './bucket_source.js';
import { PreparedParameterIndexLookupCreator } from './parameter_index_lookup_creator.js';

/**
 * Finds bucket parameters for a given request or subscription.
 *
 * In Sync Streams, queriers are represented as a DAG structure describing how to get from connection data to bucket
 * parameters.
 *
 * As an example, consider the following stream:
 *
 * ```
 * SELECT projects.* FROM projects
 *  INNER JOIN orgs ON orgs.id = projects.org_id
 * WHERE orgs.name = auth.parameter('org')
 * ```
 *
 * This would partition data into a bucket with a single parameter (grouping by `projects.org_id`). It would also
 * prepare a lookup from `orgs.name` to `orgs.id`.
 *
 * The querier for this would have:
 *
 *  1. A single lookup stage with a single {@link plan.ParameterLookup}. That lookup would have an instantiation
 *     reflecting `auth.parameter('org')` as a `request` {@link plan.ParameterValue}.
 *  2. A single {@link plan.StreamQuerier.sourceInstantiation}, a `lookup` {@link plan.ParameterValue} referencing the
 *     lookup from step 1.
 *
 * On this prepared evaluator, lookup stages and parameter values are tracked as {@link PreparedExpandingLookup}s and
 * {@link PreparedParameterValue}s, respectively. These correspond to their definitions on sync plans, except that:
 *
 *   1. Instead of being a description of the parameter, they're a JavaScript function that can be invoked to compute
 *      parameters.
 *   2. After being called once, we can replace them with a cached value. This enables a partial instantiation, and
 *      avoids recomputing everything whenever a parameter lookup changes. In the example stream, we would run and cache
 *      the outputs of `auth.parameter('org')` for a given connection. This sub-expression would not get re-evaluated
 *      when the `org-name` -> `org.id` lookup changes.
 *
 * For queriers that don't use parameter lookups, e.g. for streams like `SELECT * FROM users WHERE id = auth.user_id()`,
 * the partial instantiation based on connection data happens to be a complete instantiation. We use this when building
 * queriers by indicating that no lookups will be used.
 */
export class RequestParameterEvaluators {
  private constructor(
    readonly stream: plan.StreamOptions,
    /**
     * Pending lookup stages, or their cached outputs.
     */
    readonly lookupStages: PreparedExpandingLookup[][],
    /**
     * Pending parameter values, or their cached outputs.
     */
    readonly parameterValues: PreparedParameterValue[]
  ) {}

  /**
   * Returns a copy of this instance.
   *
   * Since resolved values are replaced with their instantiation, we need to use closed evaluators before evaluating
   * them on inputs that might change (like parameter lookups).
   *
   * Static data (like connection parameters) can be resolved sooner, and cloning that partially-instantiated evaluator
   * graph essentially forks it. This allows us to cache connection parameters for the lifetime of the connection
   * instead of re-evaluating them on every parameter lookup change.
   */
  clone(): RequestParameterEvaluators {
    function cloneValue(value: PreparedParameterValue): PreparedParameterValue {
      switch (value.type) {
        case 'intersection':
          return { type: 'intersection', values: value.values.map(cloneValue) };
        case 'request':
        case 'lookup':
        case 'cached':
          return value;
      }
    }

    function cloneLookup(lookup: PreparedExpandingLookup): PreparedExpandingLookup {
      switch (lookup.type) {
        case 'parameter':
          // We need to clone the instantiation array as well.
          return { type: 'parameter', lookup: lookup.lookup, instantiation: lookup.instantiation.map(cloneValue) };
        case 'table_valued':
        case 'cached':
          return lookup;
      }
    }

    return new RequestParameterEvaluators(
      this.stream,
      this.lookupStages.map((stage) => stage.map(cloneLookup)),
      this.parameterValues.map(cloneValue)
    );
  }

  /**
   * Evaluates those lookups and parameter values that be evaluated without looking up parameter indexes.
   *
   * If this partial instantiation happens to be a total one (i.e. there are no remaining dynamic lookups that could
   * affect resolved parameters), returns all instantiations as an array.
   *
   * If dynamic lookups are required to resolve parameters, returns `undefined`.
   */
  partiallyInstantiate(input: PartialInstantiationInput): SqliteParameterValue[][] | undefined {
    const helper = new PartialInstantiator(input, this);

    this.lookupStages.forEach((stage, stageIndex) => {
      stage.forEach((_, indexInStage) => helper.expandingLookupSync(stageIndex, indexInStage));
    });

    return helper.tryResolveInstantiation(this.parameterValues)?.map(withoutProvenance);
  }

  /**
   * Resolves and caches all lookup stages and parameter values.
   *
   * Because this needs to lookup parameter indexes, it is asynchronous.
   */
  async instantiate(input: InstantiationInput): Promise<SqliteParameterValue[][]> {
    const helper = new FullInstantiator(input, this);

    for (let i = 0; i < this.lookupStages.length; i++) {
      // Within a stage, we can resolve lookups concurrently.
      await Promise.all(this.lookupStages[i].map((_, j) => helper.expandingLookup(i, j)));
    }

    // At this point, all lookups have been resolved and we can synchronously evaluate parameters which might depend on
    // those lookups.
    return helper.resolveInstantiation(this.parameterValues).map(withoutProvenance);
  }

  /**
   * Prepares evaluators for a description of parameter values obtained from a compiled querier in the sync plan.
   *
   * @param stream Used to show the name of the stream for debugging purposes.
   * @param lookupStages The {@link plan.StreamQuerier.lookupStages} of the querier to compile.
   * @param values The {@link plan.StreamQuerier.sourceInstantiation} of the querier to compile.
   * @param input Access to bucket and parameter sources generated for buckets and parameter lookups referenced by the
   * querier.
   * @param engine The scalar SQL engine used to evaluate operators and functions on request data.
   */
  static prepare(
    stream: plan.StreamOptions,
    lookupStages: plan.ExpandingLookup[][],
    values: plan.ParameterValue[],
    input: StreamInput,
    engine: ScalarExpressionEngine
  ) {
    const mappedStages: PreparedExpandingLookup[][] = [];
    const lookupToStage = new Map<plan.ExpandingLookup, { stage: number; index: number }>();

    function mapParameterValue(value: plan.ParameterValue): PreparedParameterValue {
      if (value.type == 'request') {
        // Prepare an expression evaluating the expression derived from request data.
        const mapper = mapExternalDataToInstantiation<plan.RequestSqlParameterValue>();
        const prepared = engine.prepareEvaluator({ filters: [], outputs: [mapper.transform(value.expr)] });
        const instantiation = mapper.instantiation;

        return {
          type: 'request',
          read(request) {
            return prepared.evaluate(parametersForRequest(request, instantiation))[0][0];
          }
        };
      } else if (value.type == 'lookup') {
        const stagePosition = lookupToStage.get(value.lookup)!;
        return { type: 'lookup', lookup: stagePosition, resultIndex: value.resultIndex };
      } else {
        return { type: 'intersection', values: mapParameterValues(value.values) };
      }
    }

    function mapParameterValues(values: plan.ParameterValue[]) {
      return values.map(mapParameterValue);
    }

    for (const stage of lookupStages) {
      const stageIndex = mappedStages.length;
      const mappedStage: PreparedExpandingLookup[] = [];
      mappedStages.push(mappedStage);

      for (const lookup of stage) {
        const index = mappedStage.length;
        lookupToStage.set(lookup, { stage: stageIndex, index });

        if (lookup.type == 'parameter') {
          mappedStage.push({
            type: 'parameter',
            lookup: input.preparedLookups.get(lookup.lookup)!,
            instantiation: mapParameterValues(lookup.instantiation)
          });
        } else {
          // Create an expression like SELECT <output> FROM table_valued(<functionInputs>) WHERE <filters>
          const mapInputs = mapExternalDataToInstantiation();
          const fn: TableValuedFunction = {
            name: lookup.functionName,
            inputs: lookup.functionInputs.map((e) => mapInputs.transformWithoutTableValued(e))
          };
          const mapOutputs = new MapSourceVisitor<plan.ColumnSqlParameterValue, TableValuedFunctionOutput>(
            ({ column }) => ({
              function: fn,
              column
            })
          );

          const prepared = engine.prepareEvaluator({
            tableValuedFunctions: [fn],
            outputs: lookup.outputs.map((e) => visitExpr(mapOutputs, e, null)),
            filters: lookup.filters.map((e) => visitExpr(mapOutputs, e, null))
          });

          mappedStage.push({
            type: 'table_valued',
            read(request) {
              return [
                ...filterParameterRows(prepared.evaluate(parametersForRequest(request, mapInputs.instantiation)))
              ];
            }
          });
        }
      }
    }

    return new RequestParameterEvaluators(stream, mappedStages, mapParameterValues(values));
  }
}

class PartialInstantiator<I extends PartialInstantiationInput = PartialInstantiationInput> {
  constructor(
    protected readonly input: I,
    protected readonly evaluators: RequestParameterEvaluators
  ) {}

  tryResolveInstantiation(params: PreparedParameterValue[]): ParameterValueWithRow[][] | undefined {
    const stages = this.evaluators.lookupStages;
    let hasUninstantiatedStage = false;
    for (let stageIndex = 0; stageIndex < stages.length; stageIndex++) {
      const stage = stages[stageIndex];
      for (let indexInStage = 0; indexInStage < stage.length; indexInStage++) {
        const resolvedValues = this.expandingLookupSync(stageIndex, indexInStage);
        if (resolvedValues == null) {
          // Requires an asynchronous lookup to instantiate.
          hasUninstantiatedStage = true;
          continue;
        }

        if (resolvedValues.length == 0) {
          // Empty lookup stages make the entire graph uninstantiable, even if they're not used as a parameter. The
          // reason for that is that queries like `WHERE 'static_value' IN (SELECT name FROM users WHERE id = auth.user_id())`
          // are implemented as lookup stages, so we can't ignore them.
          // Note that there is no construct like `OR` in a querier lookup (those always get compiled into separate
          // queries), so any stage being empty guarantees that everything is uninstantiable.
          return [];
        }
      }
    }

    if (hasUninstantiatedStage) {
      return undefined;
    }

    // If we got to this point, all stages have been resolved. So we can resolve parameters without further async work.
    return [...this.resolveInputs(params)];
  }

  protected *resolveInputs(params: PreparedParameterValue[]): Generator<ParameterValueWithRow[]> {
    const parameterValues = params.map((_, index) => {
      const cached = this.parameterSync(params, index);
      if (cached == null) {
        // This method is only called for inputs from an earlier stage, which should have been resolved at this point.
        throw new Error('Should have been able to resolve parameter from earlier stage synchronously.');
      }
      return cached;
    });

    yield* mergeValueCombinations(parameterValues);
  }

  /**
   * If possible, evaluates an element in an array of parameter values and replaces the parameter with a marker
   * indicating it as cached.
   */
  parameterSync(parent: PreparedParameterValue[], index: number): ParameterValueWithRow[] | undefined {
    const current = parent[index];
    if (current.type === 'cached') {
      return current.values;
    } else if (current.type === 'intersection') {
      const columns: ParameterValueWithRow[][] = [];
      for (let i = 0; i < current.values.length; i++) {
        const evaluated = this.parameterSync(current.values, i);
        if (evaluated == null) {
          return undefined; // Can't evaluate sub-parameter
        }
        columns.push(evaluated);
      }

      // A value is part of the intersection if every column contains it. With provenance, that's not sufficient
      // though: The instances of the value we pick from each column must also be derived from compatible source rows.
      // For example, consider an intersection of the same parameter lookup with columns `c1` and `c2`, and assume
      // that we had the following rows:
      //
      //   1. Row {c1: 'a', c2: 'b'}
      //   2. Row {c1: 'b', c2: 'a'}
      //
      // Both columns contain `a`, but from different rows of the same result set. So the intersection is empty.
      // This is exactly the constraint enforced by mergeValueCombinations, so we group each column by value and then
      // find compatible combinations among the instances of each shared value. The provenance of an intersection value
      // is the union of the provenances of all instances it was derived from.
      let byValue: Map<SqliteParameterValue, ParameterValueWithRow[][]> | null = null;
      for (const column of columns) {
        const columnByValue = new Map<SqliteParameterValue, Map<string, ParameterValueWithRow>>();
        for (const value of column) {
          if (byValue != null && !byValue.has(value.value)) {
            // Not present in an earlier column, so it can't be part of the intersection.
            continue;
          }

          let instances = columnByValue.get(value.value);
          if (instances == null) {
            instances = new Map();
            columnByValue.set(value.value, instances);
          }

          const key = provenanceKey(value.provenance);
          if (!instances.has(key)) {
            instances.set(key, value);
          }
        }

        if (byValue == null) {
          byValue = new Map();
          for (const [value, instances] of columnByValue) {
            byValue.set(value, [[...instances.values()]]);
          }
        } else {
          for (const [value, instancesPerColumn] of byValue) {
            const instances = columnByValue.get(value);
            if (instances == null) {
              byValue.delete(value);
            } else {
              instancesPerColumn.push([...instances.values()]);
            }
          }
        }

        if (byValue.size == 0) {
          // Empty intersection, we don't even need to evaluate the rest.
          break;
        }
      }

      const values: ParameterValueWithRow[] = [];
      byValue?.forEach((instancesPerColumn, value) => {
        // Different combinations can still end up with the same merged provenance (e.g. when instances from multiple
        // columns are derived from the same rows), so de-duplicate results as well.
        const seenProvenance = new Set<string>();
        for (const combination of mergeValueCombinations(instancesPerColumn)) {
          const provenance = normalizeProvenance(combination.flatMap((v) => v.provenance));
          const key = provenanceKey(provenance);
          if (!seenProvenance.has(key)) {
            seenProvenance.add(key);
            values.push({ value, provenance });
          }
        }
      });

      parent[index] = { type: 'cached', values };
      return values;
    } else if (current.type === 'lookup') {
      const resolvedLookup = this.expandingLookupSync(current.lookup.stage, current.lookup.index);
      if (resolvedLookup) {
        const values = resolvedLookup.map((row) => row[current.resultIndex]);
        parent[index] = { type: 'cached', values };
        return values;
      }
    } else if (current.type === 'request') {
      const value = current.read(this.input.request);
      const values: ParameterValueWithRow[] = isValidParameterValue(value)
        ? [
            {
              value,
              provenance: []
            }
          ]
        : [];

      parent[index] = { type: 'cached', values };
      return values;
    }

    return undefined;
  }

  expandingLookupSync(stage: number, index: number): ParameterValueWithRow[][] | undefined {
    const lookup = this.evaluators.lookupStages[stage][index];
    if (lookup.type == 'table_valued') {
      // We can evaluate this table-valued function already.
      const resultSetMarker = `table ${stage}.${index}`;
      const values = lookup.read(this.input.request).map((values, rowid) => {
        const directOrigin: VirtualSourceRow = { resultSet: resultSetMarker, row: rowid };
        const provenance: [VirtualSourceRow] = [directOrigin];
        return values.map((value) => ({ value, provenance }) satisfies ParameterValueWithRow);
      });

      this.evaluators.lookupStages[stage][index] = { type: 'cached', values };
      return values;
    } else if (lookup.type == 'cached') {
      return lookup.values;
    }

    return undefined;
  }
}

class FullInstantiator extends PartialInstantiator<InstantiationInput> {
  resolveInstantiation(params: PreparedParameterValue[]): ParameterValueWithRow[][] {
    const resolved = this.tryResolveInstantiation(params);
    if (resolved == null) {
      throw new Error('internal error: Should have been able to resolve instantiation after instantiating stages.');
    }

    return resolved;
  }

  async expandingLookup(stage: number, index: number): Promise<ParameterValueWithRow[][]> {
    const lookup = this.evaluators.lookupStages[stage][index];
    if (lookup.type == 'parameter') {
      const scope = this.input.hydrationState.getParameterIndexLookupScope(lookup.lookup);
      const resolvedLookup = lookup.lookup as PreparedParameterIndexLookupCreator;

      interface PendingLookup {
        lookup: ScopedParameterLookup;
        provenancePaths: VirtualSourceRow[][];
        resultSet: string;
      }

      // It's possible that we'll have the same logical lookup with multiple provenance values. For instance, if the
      // outputs of another lookup with two columns (where only one column is an input to this lookup) are passed into
      // this, we can have two lookups with identical keys but different provenances. This hash map de-duplicates keys.
      const pendingLookups = new HashMap<SqliteParameterValue[], PendingLookup>(
        FullInstantiator.parameterArrayEquality
      );

      let resultSetCount = 0;
      for (const values of this.resolveInputs(lookup.instantiation)) {
        const provenance: VirtualSourceRow[] = [];
        for (const value of values) {
          provenance.push(...value.provenance);
        }

        const directValues = withoutProvenance(values);
        pendingLookups.setOrUpdate(directValues, (old) => {
          if (old == null) {
            return {
              lookup: ScopedParameterLookup.normalized(scope, UnscopedParameterLookup.normalized(directValues)),
              provenancePaths: [provenance],
              resultSet: `lookup ${stage}.${index}.${resultSetCount++}`
            };
          } else {
            old.provenancePaths.push(provenance);
            return old;
          }
        });
      }

      const lookupsToProvenance = new Map<ScopedParameterLookup, PendingLookup>();
      for (const [_, pending] of pendingLookups.entries) {
        lookupsToProvenance.set(pending.lookup, pending);
      }

      const outputs = await this.input.source.getParameterSets(
        [...lookupsToProvenance.keys()],
        `Stream ${this.evaluators.stream.name} evaluating parameter on ${resolvedLookup.sourceTable.tablePattern}`
      );

      const values = outputs.flatMap(({ lookup, rows }) => {
        const { provenancePaths, resultSet } = lookupsToProvenance.get(lookup)!;
        return provenancePaths.flatMap((origin, provenanceIndex) => {
          return rows.map((row, rowid) => {
            const length = Object.entries(row).length;
            const asArray: ParameterValueWithRow[] = [];

            for (let i = 0; i < length; i++) {
              // Stream parameters generate an output row like {0: <expr>, 1: <expr>, ...}.
              const value = row[i.toString()] as SqliteParameterValue;

              // All paths share one result set because the lookup was deduplicated. Include the path index in the row
              // identity because the same output rows are instantiated once for every path.
              const directOrigin = length > 1 ? { resultSet, row: provenanceIndex * rows.length + rowid } : undefined;

              asArray.push({
                value,
                // Note: Not tracking provenance for parameters with just a single output is purely a performance
                // optimization. If there's just a single value, we don't need to correlate it with other columns in the
                // row. Not adding provenance saves some work in mergeValueCombinations.
                provenance: directOrigin != null ? [...origin, directOrigin] : origin
              });
            }
            return asArray;
          });
        });
      });

      this.evaluators.lookupStages[stage][index] = { type: 'cached', values };
      return values;
    }

    const other = this.expandingLookupSync(stage, index);
    if (other == null) {
      throw new Error('internal error: Unable to resolve non-parameter lookup synchronously?');
    }
    return other;
  }

  private static readonly parameterArrayEquality = listEquality(StableHasher.parameterValueEquality);
}

export type PreparedExpandingLookup =
  | { type: 'parameter'; lookup: ParameterIndexLookupCreator; instantiation: PreparedParameterValue[] }
  | { type: 'table_valued'; read(request: RequestParameters): SqliteParameterValue[][] }
  | { type: 'cached'; values: ParameterValueWithRow[][] };

/**
 * A {@link plan.ParameterValue} that can be evaluated against request parameters.
 *
 * Additionally, this includes the `cached` variant which allows partially instantiating parameters.
 */
export type PreparedParameterValue =
  | { type: 'request'; read(request: RequestParameters): SqliteValue }
  | { type: 'lookup'; lookup: { stage: number; index: number }; resultIndex: number }
  | { type: 'intersection'; values: PreparedParameterValue[] }
  | { type: 'cached'; values: ParameterValueWithRow[] };

interface ParameterValueWithRow {
  value: SqliteParameterValue;

  /**
   * Information on how this value was resolved.
   *
   * We track how a parameter value was resolved to be able to merge parameters correctly. A Sync Stream with multiple
   * independent parameters generates their cartesian product as buckets. When multiple parameters are resolved from the
   * same row though, we can't use the full cartesian product. As an example, consider this stream:
   *
   * ```sql
   * SELECT products.* FROM products, stores
   *   WHERE stores.name = products.store_name
   *     AND stores.region = products.region
   *     AND stores.id = subscription.parameter('store');
   * ```
   *
   * Here, the bucket shape consists of two parameters (`store_name` and `region`). But since they're derived from the
   * same `stores` row, we can't combine them freely. For each parameter, `store_name` and `region` must come from the
   * same row. Here, the `provenance` would have a single entry and both parameters would have the same
   * {@link VirtualSourceRow.resultSet}.
   *
   * For static values, such as constants or scalar values derived from request parameters, this array is empty. It's
   * also possible for this to contain more than one entry, though:
   *
   *  1. For intersection values, we track the provenance of all input values.
   *  2. It's possible to nest parameters. For instance, in the query `SELECT data.* FROM data, a, b WHERE a.a = data.a
   *     AND b.b = a.b AND data.c = b.c`, we have to parameters (`a` and `c`). `a` can be resolved from a lookup in
   *     table `a`, but we need to go through a second lookup to resolve `c`. Here, we can only combine value `c` with
   *     value `a` if the two were derived from the same row in `a`. So, the row `b` derived through `a` would include
   *     provenance elements of row `a` here.
   */
  provenance: VirtualSourceRow[];
}

interface VirtualSourceRow {
  /**
   * An opaque identifier for the result set this row was derived from.
   *
   * This only needs to be unique within a single {@link RequestParameterEvaluators} instance, since provenance values
   * are never compared across instantiations. It must not contain `:` or `,` (used in {@link provenanceKey}).
   */
  resultSet: string;
  /**
   * A number uniquely identifying this row in its result set.
   */
  row: number;
}

function rowKey(row: VirtualSourceRow): string {
  return `${row.resultSet}:${row.row}`;
}

/**
 * Removes duplicate rows from a provenance array.
 */
function normalizeProvenance(provenance: VirtualSourceRow[]): VirtualSourceRow[] {
  if (provenance.length <= 1) {
    return provenance;
  }

  const seen = new Set<string>();
  return provenance.filter((row) => {
    const key = rowKey(row);
    if (seen.has(key)) {
      return false;
    }
    seen.add(key);
    return true;
  });
}

/**
 * Returns a string key for a provenance array, treating it as a set of {@link VirtualSourceRow}s (which is how
 * {@link mergeValueCombinations} interprets it).
 */
function provenanceKey(provenance: VirtualSourceRow[]): string {
  return [...new Set(provenance.map(rowKey))].sort().join(',');
}

function withoutProvenance(source: ParameterValueWithRow[]): SqliteParameterValue[] {
  return source.map(({ value }) => value);
}

export interface PartialInstantiationInput {
  request: RequestParameters;
}

export interface InstantiationInput extends PartialInstantiationInput {
  hydrationState: HydrationState;
  source: ParameterLookupSource;
}

export function isValidParameterValueRow(row: SqliteValue[]): row is SqliteParameterValue[] {
  for (const value of row) {
    if (!isValidParameterValue(value)) {
      return false;
    }
  }

  return true;
}

export function parametersForRequest(parameters: RequestParameters, values: plan.SqlParameterValue[]): string[] {
  return values.map((v) => {
    if ('request' in v) {
      switch (v.request) {
        case 'auth':
          return parameters.rawTokenPayload;
        case 'subscription':
          return parameters.rawStreamParameters!;
        case 'connection':
          return parameters.rawUserParameters;
      }
    } else {
      throw new Error('Illegal column reference in request filter');
    }
  });
}

function* filterParameterRows(rows: SqliteValue[][]): Generator<SqliteParameterValue[]> {
  for (const row of rows) {
    if (isValidParameterValueRow(row)) {
      yield row;
    }
  }
}

/**
 * Builds a cartesian product of parameter instantiations, taking {@link ParameterValueWithRow.provenance} into account
 * to avoid combining values from different rows of the same result set.
 *
 * @param valuesByParameter An array containing possible instantiations for each parameter.
 * @returns All allowed instantiations.
 */
function* mergeValueCombinations(valuesByParameter: ParameterValueWithRow[][]): Generator<ParameterValueWithRow[]> {
  // Partial backtracking results, the current instantiation is fixed for 0..nextParameter in generateCombinations.
  const partialResults = new Array(valuesByParameter.length);
  // A map from result sets to rows used in the partial instantiation.
  const usedRows = new Map<string, number>();

  function installRowIfNoConflict(value: ParameterValueWithRow): [boolean, string[]] {
    const addedResultSets: string[] = [];

    for (const origin of value.provenance) {
      const { resultSet, row } = origin;
      const existingRow = usedRows.get(resultSet);
      if (existingRow === undefined) {
        addedResultSets.push(resultSet);
        usedRows.set(resultSet, row);
      } else if (existingRow == row) {
        continue;
      } else {
        // The current instantiation already contains a value from the same result set but derived from a different
        // row. So we must ignore this parameter value.
        return [false, addedResultSets];
      }
    }

    return [true, addedResultSets];
  }

  function uninstallResultSets(resultSets: string[]) {
    for (const rs of resultSets) {
      usedRows.delete(rs);
    }
  }

  function* generateCombinations(nextParameter: number): Generator<ParameterValueWithRow[]> {
    if (nextParameter >= valuesByParameter.length) {
      yield [...partialResults];
      return;
    }

    const availableValues = valuesByParameter[nextParameter];
    for (const available of availableValues) {
      const [canUse, addedResultSets] = installRowIfNoConflict(available);
      if (canUse) {
        partialResults[nextParameter] = available;
        yield* generateCombinations(nextParameter + 1);
      }

      uninstallResultSets(addedResultSets);
    }
  }

  yield* generateCombinations(0);
}
