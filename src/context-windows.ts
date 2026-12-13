// language: TypeScript, file: src/context-windows.ts, target: Node 18+ (AiCode plugin runtime)
// Context windows of the model ids @prismshadow/mmsp registry.ts knows, so the bridge can
// report a window the host cannot infer from an OpenAI-shaped /models listing.

export const CONTEXT_WINDOWS: Record<string, number> = {
  "MiniMax-M3": 1000000, "MiniMax-M3.1-Flash": 1000000, "MiniMax-M4": 1000000, "MiniMax/MiniMax-M4": 1000000, "Pro/moonshotai/Kimi-K2.6": 262144,
  "Pro/zai-org/GLM-5.1": 202752, "Qwen/Qwen3-Embedding-8B": 32768, "Qwen/Qwen3.5-0.8B": 262144, "Qwen/Qwen3.5-9B": 262144, "Qwen/Qwen3.6-35B-A3B": 262144,
  "Qwen/Qwen3.8-27B": 262144, "Qwen/Qwen3.8-Flash-Next": 262144, "ZHIPU/GLM-5.3-Flash": 1000000, "accounts/fireworks/models/deepseek-v4-flash": 1048576, "accounts/fireworks/models/deepseek-v4-flash-0731": 1048576,
  "accounts/fireworks/models/deepseek-v4-pro": 1048576, "accounts/fireworks/models/deepseek-v4-pro-0813": 1048576, "accounts/fireworks/models/deepseek-v4p1-flash": 1048576, "accounts/fireworks/models/glm-5p2": 1048576, "accounts/fireworks/models/glm-5p3": 1048576,
  "accounts/fireworks/models/glm-5p3-flash": 1048576, "accounts/fireworks/models/inkling": 1048576, "accounts/fireworks/models/kimi-k2p7-code": 262144, "accounts/fireworks/models/kimi-k3": 1048576, "accounts/fireworks/models/minimax-m3": 512000,
  "accounts/fireworks/models/qwen3p8-max": 1000000, "amazon/nova-2-lite-v1": 1000000, "amazon/nova-premier-v1": 1000000, "anthropic/claude-fable-5": 1000000, "anthropic/claude-fable-5.1": 1000000,
  "anthropic/claude-haiku-4.5": 200000, "anthropic/claude-haiku-5.5": 1000000, "anthropic/claude-opus-4.6": 1000000, "anthropic/claude-opus-4.7": 1000000, "anthropic/claude-opus-4.8": 1000000,
  "anthropic/claude-opus-5": 1000000, "anthropic/claude-opus-5.5": 1000000, "anthropic/claude-sonnet-5": 1000000, "anthropic/claude-sonnet-5.5": 1000000, "bytedance-seed/seed-2-1-turbo": 262144,
  "bytedance-seed/seed-2.0-code": 262144, "bytedance-seed/seed-2.0-lite": 262144, "bytedance-seed/seed-2.0-mini": 262144, "bytedance-seed/seedream-5-0-flash": 192000, "claude-fable-5": 1000000,
  "claude-haiku-5-5": 1000000, "claude-opus-4-7": 1000000, "claude-opus-4-8": 1000000, "claude-opus-5": 1000000, "claude-opus-5-5": 1000000,
  "claude-sonnet-4-6": 1000000, "claude-sonnet-5": 1000000, "claude-sonnet-5-5": 1000000, "cohere/command-a": 256000, "deepseek-ai/DeepSeek-V4-Flash": 1048576,
  "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp": 1000000, "deepseek-ai/DeepSeek-V4-Pro": 1048576, "deepseek-ai/DeepSeek-V4.1-Flash": 1048576, "deepseek-ai/deepseek-v4-pro-0813": 1048576, "deepseek-ai/deepseek-v4.1-flash": 1048576,
  "deepseek-flash": 1000000, "deepseek-v4-flash-0731": 1048576, "deepseek-v4-pro": 1000000, "deepseek-v4-pro-0813": 1000000, "deepseek-v4.1-flash": 1000000,
  "deepseek-v4.1-flash-1017": 1000000, "deepseek/deepseek-v3.2": 163840, "deepseek/deepseek-v4-flash": 1048576, "deepseek/deepseek-v4-flash-0731": 1048576, "deepseek/deepseek-v4-flash-vision-exp": 1048576,
  "deepseek/deepseek-v4-pro": 1048576, "deepseek/deepseek-v4-pro-0813": 1048576, "deepseek/deepseek-v4.1-flash": 1048576, "deepseek/deepseek-v4.1-flash-1017": 1048576, "dots-3-note-preview": 512000,
  "ernie-5.5-flash-preview": 1000000, "fish-audio/transcribe-1": 1048576, "gemini-3-flash-preview": 1048576, "gemini-3.1-flash-lite": 1048576, "gemini-3.1-pro-preview": 1048576,
  "gemini-3.5-flash-lite": 1048576, "gemini-3.6-flash": 1048576, "gemini-3.7-flash": 1048576, "gemini-3.8-flash": 1048576, "gemini-4-argon": 1048576,
  "gemini-4-carbon": 1048576, "gemini-4-hydrogen": 1048576, "gemini-4-neon": 1048576, "gemini-embedding-2": 1000000, "gemini-nano-banana-2.1": 131072,
  "gemini-nano-banana-3": 131072, "gemini-omni-1.2-flash": 131072, "glm-4.5-air": 128000, "glm-4.6v": 128000, "glm-4.7": 200000,
  "glm-5": 200000, "glm-5.1": 200000, "glm-5.2": 1000000, "glm-5.3": 1000000, "glm-5.3-flash": 1000000,
  "glm-5.3-flashx": 1000000, "glm-5.4": 1000000, "glm-5v-turbo": 202752, "global.anthropic.claude-fable-5": 1000000, "global.anthropic.claude-fable-5-1": 1000000,
  "global.anthropic.claude-haiku-5-5": 1000000, "global.anthropic.claude-opus-4-8": 1000000, "global.anthropic.claude-opus-5": 1000000, "global.anthropic.claude-opus-5-5": 1000000, "global.anthropic.claude-sonnet-4-6": 1000000,
  "global.anthropic.claude-sonnet-5": 1000000, "global.anthropic.claude-sonnet-5-5": 1000000, "google/gemini-3.1-pro-preview": 1048576, "google/gemini-3.5-flash-lite": 1048576, "google/gemini-3.6-flash": 1048576,
  "google/gemini-3.8-flash": 1048576, "google/gemini-3.8-flash-lite-tts": 262144, "google/gemini-4-argon": 1048576, "google/gemini-4-carbon": 1048576, "google/gemini-4-hydrogen": 1048576,
  "google/gemma-4-26b-a4b-it:free": 262144, "gpt-5.4": 1050000, "gpt-5.4-mini": 400000, "gpt-5.4-nano": 400000, "gpt-5.4-pro": 1050000,
  "gpt-5.5": 1050000, "gpt-5.5-pro": 1050000, "gpt-5.6": 1050000, "gpt-5.6-luna": 1050000, "gpt-5.6-sol": 1050000,
  "gpt-5.6-terra": 1050000, "gpt-6-astra": 1050000, "gpt-6-luna": 1050000, "gpt-6.1-sol": 1050000, "gpt-6.1-terra": 1050000,
  "gpt-6.2-astra": 1050000, "gpt-6.2-sol": 1050000, "gpt-transcribe": 1000000, "grok-4.7": 500000, "hy3": 256000,
  "hy3-preview": 256000, "hy4": 1024000, "hy4-preview": 1024000, "inclusionai/ling-3.0-flash-vl": 131072, "inclusionai/ling-3.1-flash": 262144,
  "inclusionai/ling-3.2-flash:free": 1048576, "kimi-k2.5": 262144, "kimi-k2.6": 262144, "kimi-k2.7-code": 262144, "kimi-k3": 1048576,
  "kimi-k3.1-pro": 1048576, "kimi-k3.1-pro-highspeed": 1048576, "kimi/kimi-k2.8-preview": 1048576, "kimi/kimi-k3": 1048576, "ling-3.0-flash": 256000,
  "ling-3.1-flash": 1000000, "longcat-2.0": 1000000, "meituan-longcat/LongCat-2.0": 1048576, "meituan/longcat-2.0": 1048756, "meta-llama/llama-4-maverick": 524288,
  "meta-llama/llama-4-scout": 1310720, "meta/muse-glimmer-30b": 131072, "meta/muse-spark-1.3": 1048576, "meta/muse-spark-open": 1048576, "meta/muse-wonder": 1048576,
  "mimo-v2.5": 1048576, "mimo-v2.5-pro": 1048576, "mimo-v2.6-flash": 1000000, "mimo-v2.6-pro": 1000000, "mimo-v2.6-ultraspeed": 1000000,
  "minimax-m2.5": 200000, "minimax-m2.7": 200000, "minimax-m3": 1000000, "minimax-m3.1-flash": 1000000, "minimax-m4": 1000000,
  "minimax/minimax-m2.5": 204800, "minimax/minimax-m2.7": 204800, "minimax/minimax-m3": 1048576, "minimax/minimax-m3.1-flash": 1048576, "minimax/minimax-m4": 1000000,
  "mistralai/codestral-2508": 256000, "mistralai/devstral-2512": 262144, "mistralai/ministral-14b-2512": 262144, "mistralai/mistral-large-4-0": 1048576, "mistralai/mistral-medium-3-5": 262144,
  "mistralai/mistral-small-2603": 262144, "moonshotai/Kimi-K2.7-Code": 262144, "moonshotai/kimi-k2.5": 262144, "moonshotai/kimi-k2.6": 262144, "moonshotai/kimi-k2.7-code": 262144,
  "moonshotai/kimi-k3": 1048576, "moonshotai/kimi-k3.1-pro": 1048576, "muse-spark-1.2-contributor": 1048576, "muse-spark-1.3-contributor": 1048576, "nvidia/nemotron-3-super-120b-a12b": 262144,
  "nvidia/nemotron-3-ultra-550b-a55b:free": 1000000, "nvidia/nemotron-3.5-lightning": 262144, "nvidia/nemotron-3.5-lightning:free": 1000000, "nvidia/nemotron-3.5-super-vl": 1048576, "nvidia/nemotron-3.5-super-vl:free": 1000000,
  "openai/gpt-5.3-codex": 400000, "openai/gpt-5.4": 1050000, "openai/gpt-5.4-mini": 400000, "openai/gpt-5.4-nano": 400000, "openai/gpt-5.4-pro": 1050000,
  "openai/gpt-5.5": 1050000, "openai/gpt-5.5-pro": 1050000, "openai/gpt-5.6-luna": 1050000, "openai/gpt-5.6-sol": 1050000, "openai/gpt-5.6-terra": 1050000,
  "openai/gpt-6-astra": 1050000, "openai/gpt-6-luna": 1050000, "openai/gpt-6.1-sol": 1050000, "openai/gpt-6.1-terra": 1050000, "openai/gpt-6.2-astra": 1050000,
  "openai/gpt-6.2-sol": 1050000, "openai/gpt-oss-120b": 131072, "openai/gpt-transcribe": 200000, "perplexity/sonar": 127072, "perplexity/sonar-pro": 200000,
  "perplexity/sonar-reasoning-pro": 128000, "qwen-text-embedding-v4": 8000, "qwen/qwen3-coder-next": 262144, "qwen/qwen3-embedding-4b": 32768, "qwen/qwen3.6-35b-a3b": 262144,
  "qwen/qwen3.7-flash": 1000000, "qwen/qwen3.7-plus": 1000000, "qwen/qwen3.8-2.4t-a95b": 1048576, "qwen/qwen3.8-27b": 1000000, "qwen/qwen3.8-flash": 1000000,
  "qwen/qwen3.8-max": 1000000, "qwen/qwen3.8-max-0902": 1000000, "qwen/qwen3.8-max-prime": 1000000, "qwen/qwen3.8-omni-flash": 1000000, "qwen/qwen4-35b-a3b": 1048576,
  "qwen/qwen4-max": 1000000, "qwen3-vl-plus": 256000, "qwen3.5-35b-a3b": 256000, "qwen3.5-flash": 1000000, "qwen3.5-plus": 1000000,
  "qwen3.6-plus": 1000000, "qwen3.7-max": 1000000, "qwen3.7-plus": 1000000, "qwen3.7-text-embedding": 128000, "qwen3.8-flash": 1000000,
  "qwen3.8-max": 1000000, "qwen3.8-max-0902": 1000000, "qwen4-max": 1000000, "recursive/flint-v1.0:free": 262144, "seed-2.0-code": 256000,
  "seed-2.0-lite": 256000, "seed-2.0-mini": 256000, "seed-2.0-pro": 256000, "seed-2.1-pro": 256000, "seed-2.1-turbo": 256000,
  "seed-evolving": 1000000, "spark-x2.5-1.7b": 1000000, "spark-x2.5-4b": 1000000, "step-3.5-flash": 256000, "step-3.7-flash": 256000,
  "step-5-preview": 1000000, "stepfun/step-3.5-flash": 262144, "stepfun/step-3.7-flash": 262144, "stepfun/step-5": 1048576, "stepfun/step-5-preview": 1048576,
  "tencent/Hy4-preview": 1048576, "tencent/hy3": 262144, "tencent/hy4": 1048576, "tencent/hy4-flash": 1048576, "tencent/hy4-preview": 1048576,
  "thinkingmachines/inkling": 524288, "x-ai/grok-4.3": 1000000, "x-ai/grok-4.5": 500000, "x-ai/grok-4.6": 500000, "x-ai/grok-4.7": 500000,
  "x-ai/grok-build-0.1": 256000, "xiaomi/mimo-v2.5": 1050000, "xiaomi/mimo-v2.5-pro": 1050000, "xiaomi/mimo-v2.6-flash": 1050000, "xiaomi/mimo-v2.6-pro": 1050000,
  "xiaomi/mimo-v2.6-pro-ultraspeed": 1048576, "z-ai/glm-4.7-flash": 200000, "z-ai/glm-5": 204800, "z-ai/glm-5.1": 204800, "z-ai/glm-5.2": 1048576,
  "z-ai/glm-5.3": 1048576, "z-ai/glm-5.3-flash": 1048576, "z-ai/glm-5.3-flashx": 1048576, "z-ai/glm-5.3-prime": 1000000, "z-ai/glm-5.4": 1048576,
  "zai-org/GLM-5.2": 1048576, "zai-org/GLM-5.3": 1048576, "zai-org/GLM-5.3-Flash": 1048576
};

/**
 * The context window of a model id: an exact match first, then the trailing segment of a
 * vendor-prefixed id (deepseek/deepseek-v4-flash falls back to deepseek-v4-flash).
 *
 * @param model - The model id as the MMSP server listed it
 * @returns The window in tokens, or undefined when the id is unknown
 */
export function contextWindowOf(model: string): number | undefined {
  if (CONTEXT_WINDOWS[model] !== undefined) return CONTEXT_WINDOWS[model];
  const slash = model.lastIndexOf("/");
  if (slash > 0) {
    const tail = model.slice(slash + 1);
    if (CONTEXT_WINDOWS[tail] !== undefined) return CONTEXT_WINDOWS[tail];
  }
  return undefined;
}
