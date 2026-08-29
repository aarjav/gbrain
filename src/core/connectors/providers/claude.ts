/**
 * providers/claude.ts — the Claude.ai live connector.
 *
 * Fetches the user's OWN conversation history from claude.ai's web API using
 * the `sessionKey` cookie. Detail payloads are returned without projection so
 * optional source archival retains every provider field/content block; the
 * `claude-export` transcript adapter owns the declared text-only projection.
 *
 * Endpoints (provisional — see CLAUDE_WEB_API_SPEC_TARGET):
 *   GET /api/organizations                                         → [{uuid, ...}]
 *   GET /api/organizations/{org}/chat_conversations                → [{uuid, name, created_at, updated_at}]
 *   GET /api/organizations/{org}/chat_conversations/{id}?tree=True&rendering_mode=messages
 *
 * No bearer re-mint: the sessionKey cookie IS the auth, so a 401 is terminal
 * (→ auth_required, no refreshAccessToken). The org id is discovered lazily and
 * memoized per client instance (each sync builds a fresh client → account-safe).
 */

import type { HostSpecTarget } from '../../bootstrap/host-specs.ts';
import type { ConnectorClient } from '../client.ts';
import type {
  ChatHistoryProvider,
  ConnectorCredential,
  ConversationStub,
  ProbeResult,
} from '../types.ts';

export const CLAUDE_BASE_URL = 'https://claude.ai';

export const CLAUDE_WEB_API_SPEC_TARGET: HostSpecTarget = {
  id: 'claude-ai-web-api-2026-08',
  status: 'provisional',
  verifiedAt: '2026-08-25',
  references: [
    'claude.ai web API (undocumented): /api/organizations, /api/organizations/{org}/chat_conversations[/{id}]',
    'src/core/transcripts/claude-export.ts (the export shape this normalizes to)',
    'test/fixtures/connectors/claude-*.json',
  ],
  note:
    'Cookie-auth (sessionKey). Org discovered via GET /api/organizations (first uuid). ' +
    'chat_conversations lists {uuid,name,created_at,updated_at}; the detail ' +
    '(?tree=True&rendering_mode=messages) returns chat_messages[] with flat text ' +
    'or content blocks; the transcript adapter projects human/assistant text. ' +
    'PROVISIONAL: shapes from public documentation + the export adapter fixtures, ' +
    'not probed live in this repo; drift alarm (no array / no chat_messages) is the backstop.',
};

const memoOrg = new WeakMap<ConnectorClient, string>();

interface OrgRow {
  uuid?: string;
}
interface ConvRow {
  uuid?: string;
  name?: string;
  created_at?: string;
  updated_at?: string;
}

async function resolveOrg(client: ConnectorClient, signal?: AbortSignal): Promise<string> {
  const cached = memoOrg.get(client);
  if (cached) return cached;
  const orgs = await client.fetchJSON<OrgRow[]>('/api/organizations', { signal });
  if (!Array.isArray(orgs) || !orgs.length || typeof orgs[0].uuid !== 'string') {
    throw new Error('claude: /api/organizations returned no org (shape drift)');
  }
  const org = orgs[0].uuid;
  memoOrg.set(client, org);
  return org;
}

export const claudeProvider: ChatHistoryProvider = {
  name: 'claude',
  spoolFormat: 'claude-export',
  strategies: ['browser-session'],
  specTarget: CLAUDE_WEB_API_SPEC_TARGET,
  baseUrl: CLAUDE_BASE_URL,

  async authHeaders(cred: ConnectorCredential): Promise<Record<string, string>> {
    const h: Record<string, string> = {};
    if (cred.cookie) h.cookie = cred.cookie;
    // claude.ai also expects this header on API calls from the web app.
    h['anthropic-client-platform'] = 'web_claude_ai';
    return h;
  },

  // No refreshAccessToken: the cookie is the durable auth; a 401 is terminal.

  async probe(client: ConnectorClient, signal?: AbortSignal): Promise<ProbeResult> {
    try {
      const org = await resolveOrg(client, signal);
      const list = await client.fetchJSON<ConvRow[]>(
        `/api/organizations/${encodeURIComponent(org)}/chat_conversations?limit=1`,
        { signal },
      );
      if (!Array.isArray(list)) {
        return { ok: false, kind: 'drift', detail: 'chat_conversations probe returned a non-array' };
      }
      return { ok: true };
    } catch (e) {
      const name = (e as { name?: string }).name;
      const msg = e instanceof Error ? e.message : String(e);
      if (name === 'ConnectorAuthError') return { ok: false, kind: 'unauthorized', detail: msg };
      if (name === 'ConnectorForbiddenError') return { ok: false, kind: 'forbidden_fingerprint', detail: msg };
      return { ok: false, kind: 'network', detail: msg };
    }
  },

  async *listConversations(
    client: ConnectorClient,
    opts: { signal?: AbortSignal; stopBefore?: string } = {},
  ): AsyncGenerator<ConversationStub> {
    const org = await resolveOrg(client, opts.signal);
    const rows = await client.fetchJSON<ConvRow[]>(
      `/api/organizations/${encodeURIComponent(org)}/chat_conversations`,
      { signal: opts.signal },
    );
    if (!Array.isArray(rows)) {
      throw new Error('claude: chat_conversations returned a non-array (shape drift)');
    }
    // Sort newest-first by updated_at (the API order is not guaranteed).
    const stubs: ConversationStub[] = rows
      .filter((r): r is ConvRow & { uuid: string } => typeof r.uuid === 'string')
      .map((r) => ({
        id: r.uuid,
        title: typeof r.name === 'string' ? r.name : undefined,
        updatedAt: (r.updated_at && String(r.updated_at)) || (r.created_at && String(r.created_at)) || '',
        createdAt: r.created_at ? String(r.created_at) : undefined,
      }))
      .sort((a, b) => (a.updatedAt < b.updatedAt ? 1 : a.updatedAt > b.updatedAt ? -1 : 0));
    for (const s of stubs) {
      if (opts.stopBefore && s.updatedAt && s.updatedAt <= opts.stopBefore) return; // rest are older
      yield s;
    }
  },

  async fetchConversation(
    client: ConnectorClient,
    id: string,
    opts: { signal?: AbortSignal } = {},
  ): Promise<Record<string, unknown>> {
    const org = await resolveOrg(client, opts.signal);
    const conv = await client.fetchJSON<Record<string, unknown>>(
      `/api/organizations/${encodeURIComponent(org)}/chat_conversations/${encodeURIComponent(id)}?tree=True&rendering_mode=messages`,
      { signal: opts.signal },
    );
    if (typeof conv.uuid !== 'string' || !conv.uuid) {
      throw new Error(`claude: conversation ${id} has no uuid (shape drift)`);
    }
    if (!Array.isArray((conv as { chat_messages?: unknown }).chat_messages)) {
      throw new Error(`claude: conversation ${id} has no chat_messages (shape drift)`);
    }
    // Do not select, trim, flatten, or rewrite provider fields here. The
    // private archive snapshots this fetched JSON structure, including
    // unknown fields and non-text content blocks. Searchable pages are the
    // adapter's separately declared derived projection.
    return conv;
  },

  sessionInstructions(): string {
    return [
      'Connect Claude with your browser session cookie:',
      '  1. Open https://claude.ai in a browser where you are logged in.',
      '  2. Open DevTools → Application → Cookies → claude.ai; copy the `sessionKey` value.',
      '  3. Run: gbrain connectors auth claude --cookie -   (paste `sessionKey=<value>`, then Ctrl-D)',
      '',
      'Your cookie is stored only on this machine at ~/.gbrain/connectors/claude.json (0600)',
      'and is sent only to claude.ai. If a sync is blocked, use the official export',
      '(Settings → Privacy → Export data) and `gbrain transcripts ingest conversations.json`.',
    ].join('\n');
  },
};
