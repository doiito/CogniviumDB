// Test-only plugin: run the real Harness tool pipeline without a model request.
import { rename, writeFile } from 'node:fs/promises';

export const name = 'cognivium-integration-check';
export const inject = ['tools'];

async function check(ctx, config) {
  const toolName = 'mcp__cognivium__search_memory';
  const tool = ctx.tools.get(toolName);
  if (!tool || tool.parameters?.type !== 'object') {
    throw new Error('Harness did not discover the configured memory tool');
  }
  const queries = config.invalidCredential ? ['aurora'] : ['aurora', 'comet', 'nebula', ''];
  const results = [];
  for (const [i, query] of queries.entries()) {
    const batch = await ctx.tools.execute({
      calls: [{ type: 'tool-call', id: `demo-${i}`, name: toolName,
        arguments: JSON.stringify({ query }) }],
      signal: AbortSignal.timeout(10000), maxParallelToolCalls: 1,
    });
    if (batch.results.length !== 1) throw new Error('Unexpected tool result count');
    const result = batch.results[0].result;
    if (result.isError) {
      results.push({ query, isError: true, error: result.error });
    } else {
      const text = result.value.content.find(block => block.type === 'text')?.text;
      const records = JSON.parse(text).records;
      results.push({ query, isError: false, ids: records.map(record => record.id) });
    }
  }
  return { tool: toolName, results };
}

export function apply(ctx, config) {
  ctx.effect(() => ctx.appReady.onReady(() => {
    void (async () => {
      let report;
      try {
        report = await check(ctx, config);
      } catch {
        report = { error: 'Harness tool check failed' };
      }
      await writeFile(config.output + '.pending', JSON.stringify(report), { mode: 0o600 });
      await rename(config.output + '.pending', config.output);
    })();
  }));
}
