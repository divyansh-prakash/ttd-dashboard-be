/**
 * services/anthropicClient.js
 *
 * Minimal Anthropic Messages API client over axios (the codebase's standard
 * HTTP client — same one used for ClickHouse), so we don't add a git-tracked
 * SDK dependency. Model: claude-opus-4-8. Uses structured output so the model
 * returns { sql, explanation } directly, and prompt caching on the schema/rules
 * system prompt so every call after the first is cheap.
 */

const axios = require('axios');

const API_URL = 'https://api.anthropic.com/v1/messages';
const MODEL   = 'claude-opus-4-8';

const OUTPUT_SCHEMA = {
  type: 'object',
  properties: {
    sql:         { type: 'string', description: 'A single read-only ClickHouse SELECT query.' },
    explanation: { type: 'string', description: 'One plain-English sentence describing what the query returns.' },
  },
  required: ['sql', 'explanation'],
  additionalProperties: false,
};

/**
 * @param {string} systemPrompt - large, stable schema + rules prompt (gets cached)
 * @param {string} userPrompt   - the user's natural-language question + run context
 * @returns {Promise<{ sql: string, explanation: string }>}
 */
async function generateSql(systemPrompt, userPrompt) {
  const apiKey = process.env.ANTHROPIC_API_KEY;
  if (!apiKey) {
    const e = new Error('ANTHROPIC_API_KEY is not set on the server.');
    e.code = 'NO_API_KEY';
    throw e;
  }

  const body = {
    model: MODEL,
    max_tokens: 1500,
    thinking: { type: 'adaptive' },
    output_config: {
      effort: 'low',
      format: { type: 'json_schema', schema: OUTPUT_SCHEMA },
    },
    system: [
      { type: 'text', text: systemPrompt, cache_control: { type: 'ephemeral' } },
    ],
    messages: [
      { role: 'user', content: userPrompt },
    ],
  };

  const resp = await axios.post(API_URL, body, {
    headers: {
      'x-api-key':         apiKey,
      'anthropic-version': '2023-06-01',
      'content-type':      'application/json',
    },
    timeout: 60000,
  });

  const data = resp.data;
  if (data.stop_reason === 'refusal') {
    const e = new Error('The request was declined by the model.');
    e.code = 'REFUSAL';
    throw e;
  }

  // structured output guarantees the first text block is valid JSON matching the schema
  const textBlock = (data.content || []).find(b => b.type === 'text');
  if (!textBlock) throw new Error('The model returned no query.');

  let parsed;
  try {
    parsed = JSON.parse(textBlock.text);
  } catch {
    throw new Error('The model returned an unparseable response.');
  }
  return { sql: parsed.sql, explanation: parsed.explanation };
}

module.exports = { generateSql, MODEL };
