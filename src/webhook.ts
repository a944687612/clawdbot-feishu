import * as http from "node:http";
import type { ClawdbotConfig, RuntimeEnv, HistoryEntry } from "openclaw/plugin-sdk";
import type { FeishuConfig } from "./types.js";
import { createEventDispatcher } from "./client.js";
import { resolveFeishuCredentials } from "./accounts.js";
import { handleFeishuMessage, type FeishuMessageEvent, type FeishuBotAddedEvent } from "./bot.js";
import { probeFeishu } from "./probe.js";

export type WebhookServerOpts = {
  config?: ClawdbotConfig;
  runtime?: RuntimeEnv;
  abortSignal?: AbortSignal;
  accountId?: string;
};

const DEFAULT_WEBHOOK_PORT = 8080;
const WEBHOOK_TIMEOUT_MS = 30000;

async function fetchBotOpenId(cfg: FeishuConfig): Promise<string | undefined> {
  try {
    const result = await probeFeishu(cfg);
    return result.ok ? result.botOpenId : undefined;
  } catch {
    return undefined;
  }
}

async function readRequestBody(req: http.IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf-8")));
    req.on("error", reject);
  });
}

export async function startWebhookServer(opts: WebhookServerOpts = {}): Promise<void> {
  const cfg = opts.config;
  if (!cfg) {
    throw new Error("Config is required for Feishu webhook server");
  }

  const feishuCfg = cfg.channels?.feishu as FeishuConfig | undefined;
  const creds = resolveFeishuCredentials(feishuCfg);
  if (!creds) {
    throw new Error("Feishu credentials not configured (appId, appSecret required)");
  }

  const log = opts.runtime?.log ?? console.log;
  const error = opts.runtime?.error ?? console.error;

  const webhookPort = feishuCfg?.webhookPort ?? DEFAULT_WEBHOOK_PORT;
  const webhookPath = feishuCfg?.webhookPath ?? "/feishu/events";

  if (!feishuCfg?.webhookPort) {
    throw new Error("channels.feishu.webhookPort is required for webhook mode");
  }

  let botOpenId: string | undefined;
  if (feishuCfg) {
    botOpenId = await fetchBotOpenId(feishuCfg);
    log(`feishu: bot open_id resolved: ${botOpenId ?? "unknown"}`);
  }

  const chatHistories = new Map<string, HistoryEntry[]>();
  const eventDispatcher = createEventDispatcher(feishuCfg);

  eventDispatcher.register({
    "im.message.receive_v1": async (data) => {
      try {
        const event = data as unknown as FeishuMessageEvent;
        await handleFeishuMessage({
          cfg,
          event,
          botOpenId,
          runtime: opts.runtime,
          chatHistories,
        });
      } catch (err) {
        error(`feishu: error handling message event: ${String(err)}`);
      }
    },
    "im.message.message_read_v1": async () => {
      // Ignore read receipts
    },
    "im.chat.member.bot.added_v1": async (data) => {
      try {
        const event = data as unknown as FeishuBotAddedEvent;
        log(`feishu: bot added to chat ${event.chat_id}`);
      } catch (err) {
        error(`feishu: error handling bot added event: ${String(err)}`);
      }
    },
    "im.chat.member.bot.deleted_v1": async (data) => {
      try {
        const event = data as unknown as { chat_id: string };
        log(`feishu: bot removed from chat ${event.chat_id}`);
      } catch (err) {
        error(`feishu: error handling bot removed event: ${String(err)}`);
      }
    },
  });

  const server = http.createServer(async (req, res) => {
    if (req.url !== webhookPath) {
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "Not Found" }));
      return;
    }

    // Handle GET request for URL verification
    if (req.method === "GET") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ message: "Feishu webhook endpoint is ready" }));
      return;
    }

    if (req.method !== "POST") {
      res.writeHead(405, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "Method Not Allowed" }));
      return;
    }

    try {
      const body = await readRequestBody(req);

      log(`feishu: webhook received request, body length: ${body.length}`);

      // Parse request body
      let requestData: any;
      try {
        requestData = JSON.parse(body);
      } catch (parseErr) {
        error(`feishu: failed to parse request body: ${String(parseErr)}`);
        res.writeHead(400, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "Invalid JSON" }));
        return;
      }

      // Handle challenge verification
      if (requestData.type === "url_verification") {
        const challenge = requestData.challenge;
        log(`feishu: handling challenge verification: ${challenge}`);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ challenge }));
        return;
      }

      // Handle normal events
      // Construct the data object with headers for SDK validation
      const eventData = {
        headers: req.headers,
        ...requestData,
      };
      const result = await eventDispatcher.invoke(eventData);

      log(`feishu: webhook response: ${JSON.stringify(result)}`);

      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(result));
    } catch (err) {
      error(`feishu: webhook request error: ${String(err)}`);
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "Internal Server Error" }));
    }
  });

  server.timeout = WEBHOOK_TIMEOUT_MS;

  return new Promise((resolve, reject) => {
    const cleanup = () => {
      server.close();
    };

    const handleAbort = () => {
      log("feishu: abort signal received, stopping webhook server");
      cleanup();
      resolve();
    };

    if (opts.abortSignal?.aborted) {
      cleanup();
      resolve();
      return;
    }

    opts.abortSignal?.addEventListener("abort", handleAbort, { once: true });

    server.on("error", (err) => {
      error(`feishu: webhook server error: ${String(err)}`);
      opts.abortSignal?.removeEventListener("abort", handleAbort);
      cleanup();
      reject(err);
    });

    server.listen(webhookPort, () => {
      log(`feishu: webhook server listening on port ${webhookPort}, path ${webhookPath}`);
    });
  });
}
