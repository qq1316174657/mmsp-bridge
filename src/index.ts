import { definePlugin, hostCall } from '@jieapi/plugin-sdk';
import { PluginRuntime } from './runtime';

// This host binds the secret API to NDJSON, not to the SDK's auto-selected binary channel.
delete process.env.AICODE_IPC_SOCKET;
delete process.env.AICODE_IPC_TOKEN;

if (Number(process.versions.node.split('.')[0]) < 22) throw new Error('MMSP Bridge requires Node.js 22 or later');
const runtime = new PluginRuntime(hostCall);
definePlugin({ handlers: runtime.handlers() });
let exiting = false;
const shutdown = (code = 0) => {
  if (exiting) return;
  exiting = true;
  const deadline = setTimeout(() => process.exit(1), 3000);
  deadline.unref();
  void runtime.shutdown().then(() => process.exit(code), () => process.exit(1));
};

function fatal(origin: string) {
  if (exiting) return;
  process.stderr.write(`[local.mmsp-bridge] ${origin}; stopping runtime\n`);
  shutdown(1);
}
process.once('uncaughtException', (_error, origin) => fatal(origin));
process.once('unhandledRejection', () => fatal('unhandledRejection'));
process.stdout.once('error', () => fatal('stdout disconnected'));
process.stdin.once('error', () => fatal('stdin disconnected'));
process.once('SIGTERM', () => shutdown());
process.once('SIGINT', () => shutdown());
process.stdin.once('end', () => shutdown());
