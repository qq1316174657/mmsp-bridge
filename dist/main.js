"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __commonJS = (cb, mod) => function __require() {
  return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));

// node_modules/@jieapi/plugin-sdk/dist/ipc.js
var require_ipc = __commonJS({
  "node_modules/@jieapi/plugin-sdk/dist/ipc.js"(exports2) {
    "use strict";
    var __createBinding = exports2 && exports2.__createBinding || (Object.create ? function(o, m, k, k2) {
      if (k2 === void 0) k2 = k;
      var desc = Object.getOwnPropertyDescriptor(m, k);
      if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
        desc = { enumerable: true, get: function() {
          return m[k];
        } };
      }
      Object.defineProperty(o, k2, desc);
    } : function(o, m, k, k2) {
      if (k2 === void 0) k2 = k;
      o[k2] = m[k];
    });
    var __setModuleDefault = exports2 && exports2.__setModuleDefault || (Object.create ? function(o, v) {
      Object.defineProperty(o, "default", { enumerable: true, value: v });
    } : function(o, v) {
      o["default"] = v;
    });
    var __importStar = exports2 && exports2.__importStar || /* @__PURE__ */ function() {
      var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function(o2) {
          var ar = [];
          for (var k in o2) if (Object.prototype.hasOwnProperty.call(o2, k)) ar[ar.length] = k;
          return ar;
        };
        return ownKeys(o);
      };
      return function(mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) {
          for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        }
        __setModuleDefault(result, mod);
        return result;
      };
    }();
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.CoalescedEventSender = exports2.PluginIpcServer = exports2.FrameDecoder = exports2.IpcError = exports2.FrameType = exports2.DEFAULT_CHUNK_BYTES = exports2.STREAM_WINDOW_BYTES = exports2.MAX_PAYLOAD_BYTES = exports2.MAX_META_BYTES = exports2.IPC_HEADER_BYTES = exports2.IPC_VERSION = exports2.IPC_MAGIC = void 0;
    exports2.isBinaryResult = isBinaryResult;
    exports2.isAsyncIterable = isAsyncIterable;
    exports2.binaryResult = binaryResult;
    exports2.encodeFrame = encodeFrame;
    var node_crypto_1 = require("node:crypto");
    var fs = __importStar(require("node:fs"));
    var node_net_1 = require("node:net");
    var path = __importStar(require("node:path"));
    exports2.IPC_MAGIC = 16707;
    exports2.IPC_VERSION = 1;
    exports2.IPC_HEADER_BYTES = 16;
    exports2.MAX_META_BYTES = 1024 * 1024;
    exports2.MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
    exports2.STREAM_WINDOW_BYTES = 256 * 1024;
    exports2.DEFAULT_CHUNK_BYTES = 64 * 1024;
    var MIN_STREAM_FRAME_COST = 4 * 1024;
    var MAX_CALLS = 8;
    var BUFFER_BUDGET = 48 * 1024 * 1024;
    var DEFAULT_REQUEST_TIMEOUT_MS = 12e4;
    var MAX_REQUEST_TIMEOUT_MS = 18e5;
    var WRITE_TIMEOUT_MS = 1e4;
    exports2.FrameType = {
      REQ: 1,
      RESP: 2,
      ERR: 3,
      STREAM_DATA: 4,
      STREAM_END: 5,
      EVENT: 6,
      PING: 7,
      PONG: 8,
      WINDOW_UPDATE: 9
    };
    var IpcError = class extends Error {
      constructor(code, message) {
        super(message);
        this.name = "IpcError";
        this.code = code;
      }
    };
    exports2.IpcError = IpcError;
    var EMPTY_BUFFER = Buffer.alloc(0);
    var TEXT_MERGE_FIELDS = ["text", "delta", "chunk", "content", "data"];
    function isValidFrameType(type) {
      return Number.isInteger(type) && type >= exports2.FrameType.REQ && type <= exports2.FrameType.WINDOW_UPDATE;
    }
    function toBuffer(data) {
      return Buffer.isBuffer(data) ? data : Buffer.from(data.buffer, data.byteOffset, data.byteLength);
    }
    function isPlainObject(value) {
      return value !== null && typeof value === "object" && !Array.isArray(value) && !(value instanceof Uint8Array);
    }
    function errorMessage(error) {
      return String((error === null || error === void 0 ? void 0 : error.message) || error);
    }
    function errorCode(error) {
      const code = error === null || error === void 0 ? void 0 : error.code;
      return typeof code === "string" && code ? code : "PLUGIN_ERROR";
    }
    function tokensEqual(a, b) {
      if (typeof a !== "string")
        return false;
      const bufA = Buffer.from(a, "utf8");
      const bufB = Buffer.from(b, "utf8");
      if (bufA.length !== bufB.length)
        return false;
      return (0, node_crypto_1.timingSafeEqual)(bufA, bufB);
    }
    function isBinaryResult(value) {
      if (value === null || typeof value !== "object")
        return false;
      const candidate = value;
      return candidate.payload instanceof Uint8Array;
    }
    function isAsyncIterable(value) {
      if (value === null || typeof value !== "object")
        return false;
      return typeof value[Symbol.asyncIterator] === "function";
    }
    function binaryResult(payload, meta) {
      return meta === void 0 ? { payload } : { meta, payload };
    }
    function encodeFrame(frame) {
      if (!isValidFrameType(frame.type)) {
        throw new IpcError("INVALID_FRAME_TYPE", "Invalid IPC frame type: " + String(frame.type));
      }
      if (!Number.isInteger(frame.streamId) || frame.streamId < 0 || frame.streamId > 4294967295) {
        throw new IpcError("INVALID_STREAM_ID", "Invalid IPC streamId: " + String(frame.streamId));
      }
      const metaBuf = frame.meta === void 0 ? EMPTY_BUFFER : Buffer.from(JSON.stringify(frame.meta), "utf8");
      if (metaBuf.length > exports2.MAX_META_BYTES) {
        throw new IpcError("META_TOO_LARGE", `Frame metadata exceeds ${exports2.MAX_META_BYTES} bytes`);
      }
      const payloadBuf = frame.payload == null ? EMPTY_BUFFER : toBuffer(frame.payload);
      if (payloadBuf.length > exports2.MAX_PAYLOAD_BYTES) {
        throw new IpcError("PAYLOAD_TOO_LARGE", `Frame payload exceeds ${exports2.MAX_PAYLOAD_BYTES} bytes`);
      }
      const out = Buffer.allocUnsafe(exports2.IPC_HEADER_BYTES + metaBuf.length + payloadBuf.length);
      out.writeUInt16BE(exports2.IPC_MAGIC, 0);
      out.writeUInt8(exports2.IPC_VERSION, 2);
      out.writeUInt8(frame.type, 3);
      out.writeUInt32BE(frame.streamId >>> 0, 4);
      out.writeUInt32BE(metaBuf.length >>> 0, 8);
      out.writeUInt32BE(payloadBuf.length >>> 0, 12);
      if (metaBuf.length > 0)
        metaBuf.copy(out, exports2.IPC_HEADER_BYTES);
      if (payloadBuf.length > 0)
        payloadBuf.copy(out, exports2.IPC_HEADER_BYTES + metaBuf.length);
      return out;
    }
    var frameMetadataSizes = /* @__PURE__ */ new WeakMap();
    var FrameDecoder = class {
      constructor(options) {
        var _a, _b;
        this.chunks = [];
        this.headOffset = 0;
        this.bufferedBytes = 0;
        this.header = null;
        this.maxMetaBytes = (_a = options === null || options === void 0 ? void 0 : options.maxMetaBytes) !== null && _a !== void 0 ? _a : exports2.MAX_META_BYTES;
        this.maxPayloadBytes = (_b = options === null || options === void 0 ? void 0 : options.maxPayloadBytes) !== null && _b !== void 0 ? _b : exports2.MAX_PAYLOAD_BYTES;
      }
      reset() {
        this.chunks = [];
        this.headOffset = 0;
        this.bufferedBytes = 0;
        this.header = null;
      }
      push(chunk) {
        const buf = toBuffer(chunk);
        if (buf.length > 0) {
          this.chunks.push(buf);
          this.bufferedBytes += buf.length;
        }
        const frames = [];
        while (true) {
          if (!this.header) {
            if (this.bufferedBytes < exports2.IPC_HEADER_BYTES)
              break;
            const hdr = this.consume(exports2.IPC_HEADER_BYTES);
            const magic = hdr.readUInt16BE(0);
            if (magic !== exports2.IPC_MAGIC) {
              this.reset();
              throw new IpcError("INVALID_MAGIC", `Invalid IPC magic: 0x${magic.toString(16)}`);
            }
            const version = hdr.readUInt8(2);
            if (version !== exports2.IPC_VERSION) {
              this.reset();
              throw new IpcError("UNSUPPORTED_VERSION", `Unsupported IPC version: ${version}`);
            }
            const type = hdr.readUInt8(3);
            if (!isValidFrameType(type)) {
              this.reset();
              throw new IpcError("INVALID_FRAME_TYPE", `Invalid IPC frame type: ${type}`);
            }
            const streamId = hdr.readUInt32BE(4);
            const metaLen = hdr.readUInt32BE(8);
            if (metaLen > this.maxMetaBytes) {
              this.reset();
              throw new IpcError("META_TOO_LARGE", `Frame metadata exceeds ${this.maxMetaBytes} bytes`);
            }
            const payloadLen = hdr.readUInt32BE(12);
            if (payloadLen > this.maxPayloadBytes) {
              this.reset();
              throw new IpcError("PAYLOAD_TOO_LARGE", `Frame payload exceeds ${this.maxPayloadBytes} bytes`);
            }
            this.header = { type, streamId, metaLen, payloadLen };
          }
          const needed = this.header.metaLen + this.header.payloadLen;
          if (this.bufferedBytes < needed)
            break;
          const metaBuf = this.header.metaLen > 0 ? this.consume(this.header.metaLen) : EMPTY_BUFFER;
          const payload = this.header.payloadLen > 0 ? this.consume(this.header.payloadLen) : EMPTY_BUFFER;
          let meta;
          if (metaBuf.length > 0) {
            try {
              const decoded = JSON.parse(metaBuf.toString("utf8"));
              if (!isPlainObject(decoded))
                throw new Error("Metadata must be a JSON object");
              meta = decoded;
            } catch (error) {
              this.reset();
              throw new IpcError("INVALID_META_JSON", "Invalid frame metadata JSON: " + errorMessage(error));
            }
          }
          const frame = {
            type: this.header.type,
            streamId: this.header.streamId,
            ...meta !== void 0 ? { meta } : {},
            payload
          };
          frameMetadataSizes.set(frame, metaBuf.length);
          frames.push(frame);
          this.header = null;
        }
        return frames;
      }
      consume(n) {
        if (n === 0)
          return EMPTY_BUFFER;
        const first = this.chunks[0];
        const avail = first.length - this.headOffset;
        if (avail >= n) {
          const slice = first.subarray(this.headOffset, this.headOffset + n);
          this.headOffset += n;
          this.bufferedBytes -= n;
          if (this.headOffset === first.length) {
            this.chunks.shift();
            this.headOffset = 0;
          }
          return slice;
        }
        const out = Buffer.allocUnsafe(n);
        let copied = 0;
        while (copied < n) {
          const head = this.chunks[0];
          const headAvail = head.length - this.headOffset;
          const toCopy = Math.min(n - copied, headAvail);
          head.copy(out, copied, this.headOffset, this.headOffset + toCopy);
          copied += toCopy;
          this.headOffset += toCopy;
          if (this.headOffset === head.length) {
            this.chunks.shift();
            this.headOffset = 0;
          }
        }
        this.bufferedBytes -= n;
        return out;
      }
    };
    exports2.FrameDecoder = FrameDecoder;
    var MAX_WRITE_BYTES = 4 * 1024 * 1024;
    var MAX_EVENT_WRITE_BYTES = 2 * 1024 * 1024;
    function frameCost(bytes) {
      return Math.max(MIN_STREAM_FRAME_COST, bytes);
    }
    function limitError() {
      return new IpcError("IPC_LIMIT", "IPC concurrency or buffer budget exceeded");
    }
    function terminalError(meta) {
      var _a;
      const result = isPlainObject(meta === null || meta === void 0 ? void 0 : meta.result) ? meta.result : void 0;
      const statuses = [meta === null || meta === void 0 ? void 0 : meta.status, result === null || result === void 0 ? void 0 : result.status, result === null || result === void 0 ? void 0 : result.type];
      if ((meta === null || meta === void 0 ? void 0 : meta.cancelled) === true || (meta === null || meta === void 0 ? void 0 : meta.cancel) === true || (result === null || result === void 0 ? void 0 : result.cancelled) === true || statuses.some((status) => status === "cancelled" || status === "canceled" || status === "aborted")) {
        return new IpcError("IPC_CANCELLED", "IPC stream cancelled");
      }
      const error = (_a = meta === null || meta === void 0 ? void 0 : meta.error) !== null && _a !== void 0 ? _a : result === null || result === void 0 ? void 0 : result.error;
      if (error != null || (meta === null || meta === void 0 ? void 0 : meta.ok) === false || (result === null || result === void 0 ? void 0 : result.ok) === false || statuses.some((status) => status === "failed" || status === "error")) {
        const detail = isPlainObject(error) ? error : result !== null && result !== void 0 ? result : meta;
        return new IpcError(typeof (detail === null || detail === void 0 ? void 0 : detail.code) === "string" ? detail.code : "IPC_STREAM_FAILED", typeof (detail === null || detail === void 0 ? void 0 : detail.message) === "string" ? detail.message : typeof error === "string" ? error : "IPC stream failed");
      }
    }
    var UploadBody = class {
      constructor(update) {
        this.update = update;
        this.queue = [];
        this.credit = exports2.STREAM_WINDOW_BYTES;
        this.ended = false;
        this.claimed = false;
        this.consumed = false;
      }
      push(frame) {
        var _a;
        if (this.ended || frame.meta !== void 0 || frame.payload.length === 0) {
          throw new IpcError("IPC_PROTOCOL_ERROR", "Invalid upload data frame");
        }
        const cost = frameCost(exports2.IPC_HEADER_BYTES + frame.payload.length);
        if (cost > this.credit)
          throw limitError();
        this.credit -= cost;
        this.queue.push({ payload: frame.payload, cost });
        (_a = this.wake) === null || _a === void 0 ? void 0 : _a.call(this);
      }
      finish(error) {
        var _a;
        this.ended = true;
        if (error) {
          this.error = error;
          this.queue = [];
        }
        (_a = this.wake) === null || _a === void 0 ? void 0 : _a.call(this);
      }
      async *[Symbol.asyncIterator]() {
        if (this.claimed)
          throw new IpcError("IPC_PROTOCOL_ERROR", "Upload body can only be consumed once");
        this.claimed = true;
        while (true) {
          if (this.error)
            throw this.error;
          const entry = this.queue.shift();
          if (entry) {
            yield entry.payload;
            this.credit += entry.cost;
            if (!this.ended)
              this.update(entry.cost);
          } else if (this.ended) {
            this.consumed = true;
            return;
          } else {
            await new Promise((resolve) => {
              this.wake = resolve;
            });
            this.wake = void 0;
          }
        }
      }
    };
    var SocketWriter = class {
      constructor(socket) {
        this.socket = socket;
        this.control = [];
        this.data = [];
        this.bytes = 0;
      }
      send(bytes, data, live) {
        return new Promise((resolve, reject) => this.enqueue({ bytes, resolve, reject, live }, data));
      }
      immediate(bytes, event = false) {
        if (event && this.bytes + bytes.length > MAX_EVENT_WRITE_BYTES)
          throw limitError();
        this.enqueue({ bytes }, false);
      }
      enqueue(packet, data) {
        var _a;
        if (this.closed || this.socket.destroyed)
          throw (_a = this.closed) !== null && _a !== void 0 ? _a : new IpcError("IPC_CLOSED", "IPC socket closed");
        if (this.control.length + this.data.length >= 64 || this.bytes + packet.bytes.length > MAX_WRITE_BYTES) {
          throw limitError();
        }
        this.bytes += packet.bytes.length;
        (data ? this.data : this.control).push(packet);
        this.pump();
      }
      pump() {
        var _a, _b, _c;
        var _d;
        if (this.closed || this.current)
          return;
        while (true) {
          const packet = (_d = this.control.shift()) !== null && _d !== void 0 ? _d : this.data.shift();
          if (!packet)
            return;
          if (packet.live && !packet.live()) {
            this.bytes -= packet.bytes.length;
            (_a = packet.reject) === null || _a === void 0 ? void 0 : _a.call(packet, new IpcError("IPC_CANCELLED", "IPC write cancelled"));
            continue;
          }
          this.current = packet;
          this.timer = setTimeout(() => this.socket.destroy(new IpcError("IPC_TIMEOUT", "IPC socket write timed out")), WRITE_TIMEOUT_MS);
          (_c = (_b = this.timer).unref) === null || _c === void 0 ? void 0 : _c.call(_b);
          this.socket.write(packet.bytes, (error) => {
            var _a2, _b2;
            if (this.current !== packet)
              return;
            clearTimeout(this.timer);
            this.current = void 0;
            this.bytes -= packet.bytes.length;
            if (error) {
              (_a2 = packet.reject) === null || _a2 === void 0 ? void 0 : _a2.call(packet, error);
              this.socket.destroy(error);
            } else {
              (_b2 = packet.resolve) === null || _b2 === void 0 ? void 0 : _b2.call(packet);
              this.pump();
            }
          });
          return;
        }
      }
      close(error) {
        var _a, _b, _c;
        this.closed = error;
        clearTimeout(this.timer);
        (_b = (_a = this.current) === null || _a === void 0 ? void 0 : _a.reject) === null || _b === void 0 ? void 0 : _b.call(_a, error);
        this.current = void 0;
        for (const packet of [...this.control.splice(0), ...this.data.splice(0)])
          (_c = packet.reject) === null || _c === void 0 ? void 0 : _c.call(packet, error);
        this.bytes = 0;
      }
    };
    var PluginIpcServer = class {
      constructor(options) {
        this.options = options;
        this.server = null;
        this.activeSocket = null;
        this.sockets = /* @__PURE__ */ new Map();
        this.closed = false;
        this.windowNegotiated = false;
        this.nextStreamId = 2147483649;
        this.bufferedBytes = 0;
        this.runningHandlers = 0;
        this.outbound = /* @__PURE__ */ new Map();
        this.inbound = /* @__PURE__ */ new Map();
        if (!options.socketPath)
          throw new IpcError("PARAM_MISSING", "socketPath is required");
        if (!options.token)
          throw new IpcError("PARAM_MISSING", "token is required");
        this.chunkBytes = Math.max(1, Math.min(exports2.DEFAULT_CHUNK_BYTES, Math.floor(options.chunkBytes || exports2.DEFAULT_CHUNK_BYTES)));
      }
      get isReady() {
        return this.activeSocket !== null && !this.activeSocket.destroyed;
      }
      get activeRequests() {
        return this.outbound.size + this.inbound.size;
      }
      async start() {
        if (this.server)
          return;
        this.closed = false;
        const { socketPath } = this.options;
        fs.mkdirSync(path.dirname(socketPath), { recursive: true });
        try {
          fs.unlinkSync(socketPath);
        } catch (error) {
          if (errorCode(error) !== "ENOENT")
            throw error;
        }
        const server = (0, node_net_1.createServer)((socket) => this.handleConnection(socket));
        this.server = server;
        await new Promise((resolve, reject) => {
          const onError = (error) => {
            server.off("listening", onListen);
            reject(error);
          };
          const onListen = () => {
            server.off("error", onError);
            try {
              fs.chmodSync(socketPath, 384);
              resolve();
            } catch (error) {
              reject(error);
            }
          };
          server.once("error", onError);
          server.once("listening", onListen);
          server.listen(socketPath);
        });
        server.on("error", (error) => {
          var _a, _b;
          return (_b = (_a = this.options).onError) === null || _b === void 0 ? void 0 : _b.call(_a, error);
        });
      }
      async close() {
        this.closed = true;
        if (this.activeSocket)
          this.disconnect(this.activeSocket, new IpcError("IPC_CLOSED", "IPC server closed"));
        for (const socket of this.sockets.keys())
          socket.destroy();
        const server = this.server;
        this.server = null;
        if (server)
          await new Promise((resolve) => server.close(() => resolve()));
      }
      async sendRequest(method, params, payload, timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS) {
        const socket = this.activeSocket;
        if (!socket || socket.destroyed)
          throw new IpcError("IPC_NOT_READY", "IPC channel is not ready");
        const data = payload == null ? EMPTY_BUFFER : toBuffer(payload);
        if (data.length > exports2.MAX_PAYLOAD_BYTES)
          throw new IpcError("PAYLOAD_TOO_LARGE", "RPC payload exceeds 16 MiB");
        if (this.outbound.size >= MAX_CALLS)
          throw limitError();
        const id = this.nextStreamId;
        this.nextStreamId = id === 4294967295 ? 2147483649 : id + 1;
        const fragmented = data.length > this.chunkBytes;
        const request = encodeFrame({
          type: exports2.FrameType.REQ,
          streamId: id,
          meta: { method, params: params !== null && params !== void 0 ? params : {}, ...fragmented ? { streamed: true } : {} },
          payload: fragmented ? void 0 : data
        });
        const reserved = data.length + request.length;
        this.reserve(reserved);
        const timeout = Math.max(1, Math.min(timeoutMs || DEFAULT_REQUEST_TIMEOUT_MS, MAX_REQUEST_TIMEOUT_MS));
        return new Promise((resolve, reject) => {
          var _a;
          const timer = setTimeout(() => this.failOutbound(socket, id, new IpcError("IPC_TIMEOUT", `IPC request ${method} timed out`), true), timeout);
          (_a = timer.unref) === null || _a === void 0 ? void 0 : _a.call(timer);
          const pending = {
            resolve,
            reject,
            timer,
            chunks: [],
            bytes: 0,
            reserved,
            sent: false
          };
          this.outbound.set(id, pending);
          const live = () => this.outbound.get(id) === pending;
          void (async () => {
            await this.writer(socket).send(request, false, () => {
              if (!live())
                return false;
              pending.sent = true;
              return true;
            });
            if (!fragmented)
              return;
            for (let offset = 0; live() && offset < data.length; offset += this.chunkBytes) {
              await this.send(socket, {
                type: exports2.FrameType.STREAM_DATA,
                streamId: id,
                payload: data.subarray(offset, offset + this.chunkBytes)
              }, live);
            }
            if (live())
              await this.send(socket, { type: exports2.FrameType.STREAM_END, streamId: id }, live);
          })().catch((error) => this.failOutbound(socket, id, error, true));
        });
      }
      sendEvent(name, payloadJson = null, rawPayload) {
        const socket = this.activeSocket;
        if (!socket || socket.destroyed)
          return false;
        this.writer(socket).immediate(encodeFrame({
          type: exports2.FrameType.EVENT,
          streamId: 0,
          meta: { name, payload: payloadJson },
          payload: rawPayload
        }), true);
        return true;
      }
      handleConnection(socket) {
        var _a;
        if (this.closed || this.sockets.size >= 4) {
          socket.destroy();
          return;
        }
        const writer = new SocketWriter(socket);
        this.sockets.set(socket, writer);
        const decoder = new FrameDecoder();
        let authenticated = false;
        const handshake = setTimeout(() => socket.destroy(), WRITE_TIMEOUT_MS);
        (_a = handshake.unref) === null || _a === void 0 ? void 0 : _a.call(handshake);
        socket.on("data", (chunk) => {
          var _a2, _b, _c, _d;
          try {
            for (const frame of decoder.push(chunk)) {
              if (!authenticated) {
                if (frame.type !== exports2.FrameType.PING || frame.payload.length || !tokensEqual((_a2 = frame.meta) === null || _a2 === void 0 ? void 0 : _a2.token, this.options.token)) {
                  socket.destroy();
                  return;
                }
                clearTimeout(handshake);
                authenticated = true;
                const previous = this.activeSocket;
                if (previous) {
                  this.disconnect(previous, new IpcError("IPC_REPLACED", "IPC connection replaced"));
                  previous.destroy();
                }
                this.activeSocket = socket;
                this.windowNegotiated = ((_b = frame.meta) === null || _b === void 0 ? void 0 : _b.window) === exports2.STREAM_WINDOW_BYTES;
                this.control(socket, {
                  type: exports2.FrameType.PONG,
                  streamId: frame.streamId,
                  meta: this.windowNegotiated ? { ok: true, window: exports2.STREAM_WINDOW_BYTES } : { ok: true }
                });
                (_d = (_c = this.options).onReady) === null || _d === void 0 ? void 0 : _d.call(_c);
              } else if (this.activeSocket === socket && !socket.destroyed) {
                this.dispatch(socket, frame);
              }
            }
          } catch (error) {
            socket.destroy(error instanceof Error ? error : new Error(errorMessage(error)));
          }
        });
        socket.on("error", (error) => {
          var _a2, _b;
          return (_b = (_a2 = this.options).onError) === null || _b === void 0 ? void 0 : _b.call(_a2, error);
        });
        socket.on("close", () => {
          var _a2, _b;
          clearTimeout(handshake);
          const error = new IpcError("IPC_CLOSED", "IPC connection closed");
          writer.close(error);
          this.sockets.delete(socket);
          if (this.activeSocket === socket) {
            this.disconnect(socket, error);
            (_b = (_a2 = this.options).onClose) === null || _b === void 0 ? void 0 : _b.call(_a2);
          }
        });
      }
      disconnect(socket, error) {
        this.activeSocket = null;
        for (const id of this.inbound.keys())
          this.abortInbound(id, error);
        for (const id of this.outbound.keys())
          this.failOutbound(socket, id, error, false);
      }
      dispatch(socket, frame) {
        var _a, _b, _c;
        const { type, streamId: id, meta } = frame;
        if (type === exports2.FrameType.PING) {
          this.control(socket, { type: exports2.FrameType.PONG, streamId: id, meta });
        } else if (type === exports2.FrameType.EVENT) {
          const name = typeof (meta === null || meta === void 0 ? void 0 : meta.name) === "string" ? meta.name : typeof (meta === null || meta === void 0 ? void 0 : meta.method) === "string" ? meta.method : "";
          if (name && this.options.onEvent)
            this.options.onEvent(name, meta === null || meta === void 0 ? void 0 : meta.payload, frame.payload);
          else if (frame.payload.length)
            (_b = (_a = this.options).onError) === null || _b === void 0 ? void 0 : _b.call(_a, new IpcError("BINARY_UNSUPPORTED", `Unhandled binary event ${name}`));
        } else if (type === exports2.FrameType.REQ) {
          this.receiveRequest(socket, frame);
        } else if (this.outbound.has(id)) {
          this.receiveResult(socket, frame);
        } else {
          const call = this.inbound.get(id);
          if (!call || call.controller.signal.aborted)
            return;
          try {
            if (type === exports2.FrameType.ERR || type === exports2.FrameType.STREAM_END && ((meta === null || meta === void 0 ? void 0 : meta.cancelled) === true || (meta === null || meta === void 0 ? void 0 : meta.cancel) === true)) {
              this.abortInbound(id, new IpcError("IPC_CANCELLED", "IPC request cancelled"));
              this.control(socket, { type: exports2.FrameType.STREAM_END, streamId: id, meta: { cancelled: true } });
            } else if (type === exports2.FrameType.WINDOW_UPDATE) {
              const bytes = Number(meta === null || meta === void 0 ? void 0 : meta.bytes);
              if (!this.windowNegotiated || frame.payload.length || !Number.isInteger(bytes) || typeof (meta === null || meta === void 0 ? void 0 : meta.bytes) !== "number" || bytes <= 0 || bytes > exports2.STREAM_WINDOW_BYTES)
                throw limitError();
              if (call.responseStream && call.credit + bytes <= exports2.STREAM_WINDOW_BYTES) {
                call.credit += bytes;
                (_c = call.wakeCredit) === null || _c === void 0 ? void 0 : _c.call(call);
              }
            } else if (type === exports2.FrameType.STREAM_DATA || type === exports2.FrameType.STREAM_END) {
              this.receiveBody(socket, call, frame);
            }
          } catch (error) {
            this.abortInbound(id, error);
            this.replyError(socket, id, error);
          }
        }
      }
      receiveRequest(socket, frame) {
        var _a;
        var _b;
        const { streamId: id, meta, payload } = frame;
        try {
          if (!id || id > 2147483647 || this.inbound.has(id))
            throw new IpcError("IPC_PROTOCOL_ERROR", "Invalid or duplicate request ID");
          const method = typeof (meta === null || meta === void 0 ? void 0 : meta.method) === "string" ? meta.method : "";
          if (!method || !this.options.onRequest)
            throw new IpcError("METHOD_UNKNOWN", method || "Missing method");
          if (this.inbound.size >= MAX_CALLS || this.runningHandlers >= MAX_CALLS)
            throw limitError();
          const upload = (meta === null || meta === void 0 ? void 0 : meta.upload) === true;
          const fragmented = (meta === null || meta === void 0 ? void 0 : meta.streamed) === true;
          if (upload && (!this.windowNegotiated || fragmented || payload.length)) {
            throw new IpcError("BINARY_UNSUPPORTED", "Invalid or unsupported streaming upload");
          }
          const params = isPlainObject(meta === null || meta === void 0 ? void 0 : meta.args) ? meta.args : isPlainObject(meta === null || meta === void 0 ? void 0 : meta.params) ? meta.params : {};
          const reserved = ((_b = frameMetadataSizes.get(frame)) !== null && _b !== void 0 ? _b : 0) + payload.length;
          this.reserve(reserved);
          const requestedTimeout = typeof (meta === null || meta === void 0 ? void 0 : meta.timeoutMs) === "number" ? meta.timeoutMs : DEFAULT_REQUEST_TIMEOUT_MS;
          const timeout = Math.max(1, Math.min(requestedTimeout, MAX_REQUEST_TIMEOUT_MS));
          const timer = setTimeout(() => {
            this.abortInbound(id, new IpcError("IPC_TIMEOUT", "IPC handler timed out"));
            this.replyError(socket, id, new IpcError("IPC_TIMEOUT", "IPC handler timed out"));
          }, timeout);
          (_a = timer.unref) === null || _a === void 0 ? void 0 : _a.call(timer);
          const call = {
            method,
            params,
            controller: new AbortController(),
            timer,
            responseStream: true,
            running: false,
            reserved,
            fragmentBytes: payload.length,
            credit: exports2.STREAM_WINDOW_BYTES
          };
          this.inbound.set(id, call);
          if (upload) {
            call.upload = new UploadBody((bytes) => this.control(socket, { type: exports2.FrameType.WINDOW_UPDATE, streamId: id, meta: { bytes } }));
            this.runHandler(socket, id, call, EMPTY_BUFFER);
          } else if (fragmented) {
            call.fragments = payload.length ? [payload] : [];
          } else {
            this.runHandler(socket, id, call, payload);
          }
        } catch (error) {
          this.replyError(socket, id, error);
        }
      }
      receiveBody(socket, call, frame) {
        const final = frame.type === exports2.FrameType.STREAM_END;
        const error = final ? terminalError(frame.meta) : void 0;
        if (error)
          throw error;
        if (call.upload) {
          if (final) {
            if (frame.payload.length)
              throw new IpcError("IPC_PROTOCOL_ERROR", "Upload end must not contain bytes");
            call.upload.finish();
          } else
            call.upload.push(frame);
          return;
        }
        if (!call.fragments || !final && frame.meta !== void 0)
          throw new IpcError("IPC_PROTOCOL_ERROR", "Unexpected request body");
        const bytes = frame.payload.length;
        if (call.fragmentBytes + bytes > exports2.MAX_PAYLOAD_BYTES)
          throw new IpcError("PAYLOAD_TOO_LARGE", "RPC payload exceeds 16 MiB");
        if (bytes) {
          const cost = frameCost(bytes);
          this.reserve(cost);
          call.reserved += cost;
          call.fragmentBytes += bytes;
          call.fragments.push(frame.payload);
        }
        if (final) {
          const payload = Buffer.concat(call.fragments, call.fragmentBytes);
          call.fragments = void 0;
          this.runHandler(socket, frame.streamId, call, payload);
        }
      }
      runHandler(socket, id, call, payload) {
        call.running = true;
        this.runningHandlers++;
        const signal = call.controller.signal;
        const live = () => !signal.aborted && this.activeSocket === socket;
        void (async () => {
          var _a;
          try {
            const result = await this.options.onRequest(call.method, call.params, {
              method: call.method,
              streamId: id,
              signal,
              payload,
              ...call.upload ? { payloadStream: call.upload } : {}
            });
            if (!live())
              return;
            if (call.upload && !call.upload.consumed)
              throw new IpcError("UPLOAD_INCOMPLETE", "Handler returned before consuming the upload");
            if (isAsyncIterable(result)) {
              await this.sendIterable(socket, id, call, result, live);
            } else if (result instanceof Uint8Array || isBinaryResult(result)) {
              const binary = result instanceof Uint8Array ? { payload: result } : result;
              await this.sendBinary(socket, id, call, binary, live);
            } else {
              const normalized = result !== null && result !== void 0 ? result : null;
              const json = JSON.stringify(normalized);
              if (Buffer.byteLength(json) <= this.chunkBytes - 16) {
                await this.send(socket, { type: exports2.FrameType.RESP, streamId: id, meta: { result: normalized } }, live);
              } else {
                await this.sendBinary(socket, id, call, { meta: { encoding: "json" }, payload: Buffer.from(json) }, live);
              }
            }
          } catch (error) {
            if (live()) {
              (_a = call.upload) === null || _a === void 0 ? void 0 : _a.finish(error);
              this.replyError(socket, id, error);
            }
          } finally {
            this.runningHandlers--;
            this.finishInbound(id, call);
          }
        })();
      }
      async sendIterable(socket, id, call, iterable, live) {
        var _a;
        const iterator = iterable[Symbol.asyncIterator]();
        let done = false;
        try {
          while (live()) {
            const step = await raceWithAbort(iterator.next(), call.controller.signal);
            if (step.aborted)
              return;
            if (step.value.done) {
              done = true;
              const meta = step.value.value === void 0 ? { ok: true } : { ok: true, result: step.value.value };
              const bytes = encodeFrame({ type: exports2.FrameType.STREAM_END, streamId: id, meta });
              if (bytes.length > exports2.STREAM_WINDOW_BYTES)
                throw limitError();
              await this.send(socket, { type: exports2.FrameType.STREAM_END, streamId: id, meta }, live, call.responseStream ? call : void 0);
              return;
            }
            const chunk = step.value.value;
            if (chunk instanceof Uint8Array)
              await this.sendData(socket, id, call, chunk, void 0, live);
            else if (isPlainObject(chunk) && Object.keys(chunk).length > 0 && Object.keys(chunk).every((k) => k === "meta" || k === "payload") && (chunk.payload == null || chunk.payload instanceof Uint8Array) && (chunk.meta === void 0 || isPlainObject(chunk.meta))) {
              await this.sendData(socket, id, call, chunk.payload, chunk.meta, live);
            } else if (chunk !== void 0) {
              await this.sendData(socket, id, call, void 0, isPlainObject(chunk) ? chunk : { value: chunk }, live);
            }
          }
        } finally {
          if (!done)
            await ((_a = iterator.return) === null || _a === void 0 ? void 0 : _a.call(iterator).catch(() => void 0));
        }
      }
      async sendBinary(socket, id, call, result, live) {
        const { payload, meta } = result;
        if (payload.length > exports2.MAX_PAYLOAD_BYTES)
          throw new IpcError("PAYLOAD_TOO_LARGE", "Use an AsyncIterable for bytes beyond 16 MiB");
        this.reserve(payload.length);
        try {
          if (payload.length <= this.chunkBytes) {
            const bytes = encodeFrame({ type: exports2.FrameType.RESP, streamId: id, meta, payload });
            if (call.responseStream && bytes.length > exports2.STREAM_WINDOW_BYTES)
              throw limitError();
            await this.writer(socket).send(bytes, false, live);
          } else {
            await this.send(socket, { type: exports2.FrameType.RESP, streamId: id, meta: { ...meta, streamed: true } }, live, call.responseStream && meta && Object.keys(meta).length ? call : void 0);
            await this.sendData(socket, id, call, payload, void 0, live);
            await this.send(socket, { type: exports2.FrameType.STREAM_END, streamId: id, meta: { ok: true } }, live);
          }
        } finally {
          this.bufferedBytes -= payload.length;
        }
      }
      async sendData(socket, id, call, bytes, meta, live) {
        const payload = bytes == null ? EMPTY_BUFFER : bytes;
        let offset = 0;
        do {
          const end = Math.min(offset + this.chunkBytes, payload.length);
          await this.send(socket, {
            type: exports2.FrameType.STREAM_DATA,
            streamId: id,
            meta: offset === 0 ? meta : void 0,
            payload: payload.subarray(offset, end)
          }, live, call.responseStream ? call : void 0);
          offset = end;
        } while (offset < payload.length && live());
      }
      receiveResult(socket, frame) {
        var _a, _b;
        const { streamId: id, type, meta, payload } = frame;
        const pending = this.outbound.get(id);
        try {
          if (type === exports2.FrameType.ERR) {
            const code = typeof (meta === null || meta === void 0 ? void 0 : meta.code) === "string" ? meta.code : "HOST_ERROR";
            throw new IpcError(["IPC_CLOSED", "IPC_NOT_READY"].includes(code) ? "IPC_REMOTE_ERROR" : code, typeof (meta === null || meta === void 0 ? void 0 : meta.message) === "string" ? meta.message : "IPC request failed");
          }
          if (type === exports2.FrameType.RESP && !pending.meta && (meta === null || meta === void 0 ? void 0 : meta.streamed) !== true) {
            this.completeOutbound(id, meta, payload);
            return;
          }
          if (type === exports2.FrameType.RESP && !pending.meta) {
            const { streamed: _, ...header } = meta;
            pending.meta = header;
          } else if (type === exports2.FrameType.STREAM_END) {
            const error = terminalError(meta);
            if (error)
              throw error;
            if (!pending.meta)
              throw new IpcError("STREAM_REQUIRED", "RPC received a byte stream instead of a finite response");
          } else if (type !== exports2.FrameType.STREAM_DATA || !pending.meta || meta !== void 0) {
            throw new IpcError("IPC_PROTOCOL_ERROR", "Unexpected RPC response frame");
          }
          if (pending.bytes + payload.length > exports2.MAX_PAYLOAD_BYTES)
            throw new IpcError("PAYLOAD_TOO_LARGE", "RPC response exceeds 16 MiB");
          const cost = ((_a = frameMetadataSizes.get(frame)) !== null && _a !== void 0 ? _a : 0) + (payload.length ? frameCost(payload.length) : 0);
          this.reserve(cost);
          pending.reserved += cost;
          pending.bytes += payload.length;
          if (payload.length)
            pending.chunks.push(payload);
          if (this.windowNegotiated && (type === exports2.FrameType.STREAM_DATA || type === exports2.FrameType.STREAM_END || type === exports2.FrameType.RESP && (meta === null || meta === void 0 ? void 0 : meta.streamed) === true)) {
            const cost2 = frameCost(exports2.IPC_HEADER_BYTES + ((_b = frameMetadataSizes.get(frame)) !== null && _b !== void 0 ? _b : 0) + payload.length);
            this.control(socket, { type: exports2.FrameType.WINDOW_UPDATE, streamId: id, meta: { bytes: cost2 } });
          }
          if (type === exports2.FrameType.STREAM_END)
            this.completeOutbound(id, { ...pending.meta, ...meta }, Buffer.concat(pending.chunks, pending.bytes));
        } catch (error) {
          this.failOutbound(socket, id, error, type !== exports2.FrameType.ERR && type !== exports2.FrameType.STREAM_END);
        }
      }
      completeOutbound(id, meta, payload) {
        var _a;
        let value;
        if ((meta === null || meta === void 0 ? void 0 : meta.encoding) === "json" && payload.length)
          value = JSON.parse(payload.toString("utf8"));
        else if (payload.length)
          value = { meta: meta !== null && meta !== void 0 ? meta : {}, payload };
        else if (meta && Object.prototype.hasOwnProperty.call(meta, "result"))
          value = meta.result;
        else
          value = meta !== null && meta !== void 0 ? meta : null;
        (_a = this.removeOutbound(id)) === null || _a === void 0 ? void 0 : _a.resolve(value);
      }
      removeOutbound(id) {
        const entry = this.outbound.get(id);
        if (!entry)
          return;
        this.outbound.delete(id);
        clearTimeout(entry.timer);
        this.bufferedBytes -= entry.reserved;
        return entry;
      }
      failOutbound(socket, id, error, cancel) {
        const entry = this.removeOutbound(id);
        if (!entry)
          return;
        entry.reject(error);
        if (cancel && entry.sent) {
          setImmediate(() => {
            if (this.activeSocket === socket && !socket.destroyed) {
              this.control(socket, { type: exports2.FrameType.STREAM_END, streamId: id, meta: { cancelled: true } });
            }
          });
        }
      }
      abortInbound(id, error) {
        var _a, _b;
        const call = this.inbound.get(id);
        if (!call)
          return;
        (_a = call.upload) === null || _a === void 0 ? void 0 : _a.finish(error);
        call.controller.abort();
        (_b = call.wakeCredit) === null || _b === void 0 ? void 0 : _b.call(call);
        this.finishInbound(id, call);
      }
      finishInbound(id, call) {
        if (this.inbound.get(id) !== call)
          return;
        this.inbound.delete(id);
        clearTimeout(call.timer);
        this.bufferedBytes -= call.reserved;
      }
      reserve(bytes) {
        if (this.bufferedBytes + bytes > BUFFER_BUDGET)
          throw limitError();
        this.bufferedBytes += bytes;
      }
      writer(socket) {
        const writer = this.sockets.get(socket);
        if (!writer)
          throw new IpcError("IPC_CLOSED", "IPC connection closed");
        return writer;
      }
      async send(socket, frame, live, credit) {
        const bytes = encodeFrame(frame);
        if (credit && this.windowNegotiated) {
          const cost = frameCost(bytes.length);
          if (cost > exports2.STREAM_WINDOW_BYTES)
            throw limitError();
          while (live() && credit.credit < cost) {
            await new Promise((resolve) => {
              credit.wakeCredit = resolve;
            });
            credit.wakeCredit = void 0;
          }
          if (!live())
            throw new IpcError("IPC_CANCELLED", "IPC stream cancelled");
          credit.credit -= cost;
        }
        await this.writer(socket).send(bytes, frame.type === exports2.FrameType.STREAM_DATA, live);
      }
      control(socket, frame) {
        if (socket.destroyed || this.activeSocket !== socket)
          return;
        try {
          this.writer(socket).immediate(encodeFrame(frame));
        } catch (error) {
          socket.destroy(error);
        }
      }
      replyError(socket, id, error) {
        this.control(socket, { type: exports2.FrameType.ERR, streamId: id, meta: {
          code: errorCode(error).slice(0, 128),
          message: errorMessage(error).slice(0, 2e3)
        } });
      }
    };
    exports2.PluginIpcServer = PluginIpcServer;
    function raceWithAbort(promise, signal) {
      if (signal.aborted) {
        return Promise.resolve({ aborted: true });
      }
      return new Promise((resolve, reject) => {
        const onAbort = () => {
          resolve({ aborted: true });
        };
        signal.addEventListener("abort", onAbort, { once: true });
        promise.then((value) => {
          signal.removeEventListener("abort", onAbort);
          resolve({ aborted: false, value });
        }, (error) => {
          signal.removeEventListener("abort", onAbort);
          if (signal.aborted)
            resolve({ aborted: true });
          else
            reject(error);
        });
      });
    }
    function defaultMergePayload(previous, incoming) {
      if (typeof previous === "string" && typeof incoming === "string") {
        return previous + incoming;
      }
      if (isPlainObject(previous) && isPlainObject(incoming)) {
        for (const field of TEXT_MERGE_FIELDS) {
          const prevVal = previous[field];
          const nextVal = incoming[field];
          if (typeof prevVal === "string" && typeof nextVal === "string") {
            return { ...previous, ...incoming, [field]: prevVal + nextVal };
          }
        }
        return { ...previous, ...incoming };
      }
      return incoming;
    }
    var CoalescedEventSender = class {
      constructor(options) {
        var _a, _b;
        this.buffer = /* @__PURE__ */ new Map();
        this.windowMs = (_a = options.windowMs) !== null && _a !== void 0 ? _a : 16;
        this.send = options.send;
        this.merge = (_b = options.merge) !== null && _b !== void 0 ? _b : (prev, next) => defaultMergePayload(prev, next);
      }
      get pendingSize() {
        return this.buffer.size;
      }
      push(name, payload, keyOrOptions) {
        var _a, _b;
        const key = typeof keyOrOptions === "string" ? keyOrOptions : keyOrOptions === null || keyOrOptions === void 0 ? void 0 : keyOrOptions.key;
        const rawPayload = typeof keyOrOptions === "object" && keyOrOptions !== null ? keyOrOptions.rawPayload : void 0;
        if (!key || rawPayload !== void 0 || this.windowMs <= 0) {
          this.flush();
          this.send(name, payload, rawPayload);
          return;
        }
        const existing = this.buffer.get(key);
        if (existing) {
          if (existing.name !== name) {
            this.flush(key);
            this.buffer.set(key, { name, payload });
          } else {
            existing.payload = this.merge(existing.payload, payload, key);
          }
        } else {
          this.buffer.set(key, { name, payload });
        }
        if (!this.timer) {
          this.timer = setTimeout(() => {
            this.timer = void 0;
            this.flush();
          }, this.windowMs);
          (_b = (_a = this.timer).unref) === null || _b === void 0 ? void 0 : _b.call(_a);
        }
      }
      flush(key) {
        if (key !== void 0) {
          const entry = this.buffer.get(key);
          if (!entry)
            return;
          this.buffer.delete(key);
          if (this.buffer.size === 0 && this.timer) {
            clearTimeout(this.timer);
            this.timer = void 0;
          }
          this.send(entry.name, entry.payload);
          return;
        }
        if (this.timer) {
          clearTimeout(this.timer);
          this.timer = void 0;
        }
        if (this.buffer.size === 0)
          return;
        const entries = Array.from(this.buffer.values());
        this.buffer.clear();
        for (const entry of entries) {
          this.send(entry.name, entry.payload);
        }
      }
      dispose(flushRemaining = true) {
        if (flushRemaining) {
          this.flush();
        } else {
          if (this.timer) {
            clearTimeout(this.timer);
            this.timer = void 0;
          }
          this.buffer.clear();
        }
      }
    };
    exports2.CoalescedEventSender = CoalescedEventSender;
  }
});

// node_modules/@jieapi/plugin-sdk/dist/index.js
var require_dist = __commonJS({
  "node_modules/@jieapi/plugin-sdk/dist/index.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.sessions = exports2.workspaces = exports2.permissions = exports2.isBinaryResult = exports2.isAsyncIterable = exports2.encodeFrame = exports2.binaryResult = exports2.PluginIpcServer = exports2.MAX_PAYLOAD_BYTES = exports2.MAX_META_BYTES = exports2.IpcError = exports2.IPC_VERSION = exports2.IPC_MAGIC = exports2.IPC_HEADER_BYTES = exports2.FrameType = exports2.FrameDecoder = exports2.DEFAULT_CHUNK_BYTES = exports2.CoalescedEventSender = void 0;
    exports2.toolDelegate = toolDelegate;
    exports2.hostCall = hostCall2;
    exports2.emit = emit;
    exports2.emitWorkflowEvent = emitWorkflowEvent;
    exports2.createEventCoalescer = createEventCoalescer;
    exports2.log = log;
    exports2.definePlugin = definePlugin2;
    var readline_1 = require("readline");
    var ipc_js_1 = require_ipc();
    var ipc_js_2 = require_ipc();
    Object.defineProperty(exports2, "CoalescedEventSender", { enumerable: true, get: function() {
      return ipc_js_2.CoalescedEventSender;
    } });
    Object.defineProperty(exports2, "DEFAULT_CHUNK_BYTES", { enumerable: true, get: function() {
      return ipc_js_2.DEFAULT_CHUNK_BYTES;
    } });
    Object.defineProperty(exports2, "FrameDecoder", { enumerable: true, get: function() {
      return ipc_js_2.FrameDecoder;
    } });
    Object.defineProperty(exports2, "FrameType", { enumerable: true, get: function() {
      return ipc_js_2.FrameType;
    } });
    Object.defineProperty(exports2, "IPC_HEADER_BYTES", { enumerable: true, get: function() {
      return ipc_js_2.IPC_HEADER_BYTES;
    } });
    Object.defineProperty(exports2, "IPC_MAGIC", { enumerable: true, get: function() {
      return ipc_js_2.IPC_MAGIC;
    } });
    Object.defineProperty(exports2, "IPC_VERSION", { enumerable: true, get: function() {
      return ipc_js_2.IPC_VERSION;
    } });
    Object.defineProperty(exports2, "IpcError", { enumerable: true, get: function() {
      return ipc_js_2.IpcError;
    } });
    Object.defineProperty(exports2, "MAX_META_BYTES", { enumerable: true, get: function() {
      return ipc_js_2.MAX_META_BYTES;
    } });
    Object.defineProperty(exports2, "MAX_PAYLOAD_BYTES", { enumerable: true, get: function() {
      return ipc_js_2.MAX_PAYLOAD_BYTES;
    } });
    Object.defineProperty(exports2, "PluginIpcServer", { enumerable: true, get: function() {
      return ipc_js_2.PluginIpcServer;
    } });
    Object.defineProperty(exports2, "binaryResult", { enumerable: true, get: function() {
      return ipc_js_2.binaryResult;
    } });
    Object.defineProperty(exports2, "encodeFrame", { enumerable: true, get: function() {
      return ipc_js_2.encodeFrame;
    } });
    Object.defineProperty(exports2, "isAsyncIterable", { enumerable: true, get: function() {
      return ipc_js_2.isAsyncIterable;
    } });
    Object.defineProperty(exports2, "isBinaryResult", { enumerable: true, get: function() {
      return ipc_js_2.isBinaryResult;
    } });
    exports2.permissions = {
      request: (options) => hostCall2("host.permissions.request", options),
      cancel: (requestId) => hostCall2("host.permissions.cancel", { requestId })
    };
    exports2.workspaces = {
      upsert: (backendId, workspaceList) => hostCall2("host.workspaces.upsert", { backendId, workspaces: workspaceList }),
      remove: (backendId, workspaceIds) => hostCall2("host.workspaces.remove", { backendId, workspaceIds }),
      set: (backendId, workspaceList) => hostCall2("host.workspaces.set", { backendId, workspaces: workspaceList })
    };
    exports2.sessions = {
      upsert: (sourceId, sessionList) => hostCall2("host.sessions.upsert", { sourceId, sessions: sessionList }),
      remove: (sourceId, sessionIds) => hostCall2("host.sessions.remove", { sourceId, sessionIds }),
      replaceAll: (sourceId, sessionList) => hostCall2("host.sessions.replaceAll", { sourceId, sessions: sessionList }),
      setLoading: (sourceId, loading) => hostCall2("host.sessions.setLoading", { sourceId, loading }),
      setError: (sourceId, error) => hostCall2("host.sessions.setError", error === void 0 ? { sourceId } : { sourceId, error }),
      setThinking: (sourceId, sessionId, visible, text) => hostCall2("host.sessions.setThinking", text === void 0 ? { sourceId, sessionId, visible } : { sourceId, sessionId, visible, text })
    };
    function toolDelegate(execute) {
      const executions = /* @__PURE__ */ new Map();
      const retired = /* @__PURE__ */ new Map();
      function retire(id) {
        retired.set(id, Date.now() + 31 * 6e4);
      }
      function release(id, execution) {
        executions.delete(id);
        retire(id);
        clearTimeout(execution.timer);
        execution.controller.abort();
        void execution.iterator.return(null).catch(() => void 0);
      }
      return async (args) => {
        var _a, _b;
        const { executionId, runId, callId, toolName, operation } = args;
        if (typeof executionId !== "string" || !executionId || typeof runId !== "string" || typeof callId !== "string" || typeof toolName !== "string") {
          throw new Error("Invalid tool delegation identity");
        }
        let execution = executions.get(executionId);
        if (operation === "start") {
          const now = Date.now();
          for (const [id, until] of retired) {
            if (until <= now)
              retired.delete(id);
          }
          if (execution || retired.has(executionId))
            throw new Error("Duplicate tool delegation");
          if (retired.size >= 4096)
            throw new Error("Too many recent tool delegations");
          if (executions.size >= 64)
            throw new Error("Too many tool delegations");
          if (!args.arguments || typeof args.arguments !== "object" || Array.isArray(args.arguments)) {
            throw new Error("Invalid tool delegation arguments");
          }
          const controller = new AbortController();
          execution = {
            controller,
            iterator: execute({
              executionId,
              runId,
              callId,
              toolName,
              arguments: args.arguments,
              signal: controller.signal
            }),
            reading: false,
            timer: setTimeout(() => {
              const current = executions.get(executionId);
              if (current)
                release(executionId, current);
            }, 31 * 6e4),
            runId,
            callId,
            toolName
          };
          execution.timer.unref();
          executions.set(executionId, execution);
        }
        if (!execution || execution.runId !== runId || execution.callId !== callId || execution.toolName !== toolName) {
          throw new Error("Unknown tool delegation");
        }
        if (operation === "cancel") {
          release(executionId, execution);
          return { executionId, type: "completed", data: null };
        }
        if (operation !== "start" && operation !== "next")
          throw new Error("Invalid delegation operation");
        if (execution.reading)
          throw new Error("Concurrent delegation read");
        execution.reading = true;
        let timer;
        try {
          (_a = execution.pending) !== null && _a !== void 0 ? _a : execution.pending = Promise.resolve().then(() => {
            if (execution.controller.signal.aborted)
              throw new Error("Tool delegation cancelled");
            return execution.iterator.next();
          });
          const result = await Promise.race([
            execution.pending,
            new Promise((resolve) => {
              timer = setTimeout(() => resolve(null), 25e3);
            })
          ]);
          if (execution.controller.signal.aborted)
            throw new Error("Tool delegation cancelled");
          if (result === null)
            return { executionId, type: "pending" };
          execution.pending = void 0;
          if (result.done) {
            executions.delete(executionId);
            retire(executionId);
            clearTimeout(execution.timer);
            return { executionId, type: "completed", data: (_b = result.value) !== null && _b !== void 0 ? _b : null };
          }
          if (typeof result.value !== "string" || result.value.length > 64 * 1024) {
            throw new Error("Invalid delegation progress");
          }
          return { executionId, type: "progress", chunk: result.value };
        } catch (error) {
          release(executionId, execution);
          return { executionId, type: "error", message: errorMessage(error) };
        } finally {
          if (timer)
            clearTimeout(timer);
          execution.reading = false;
        }
      };
    }
    var SUPPORTED_METHODS = /* @__PURE__ */ new Set([
      "tool.invoke",
      "hook.invoke",
      "ui.invoke",
      "backend.invoke",
      "workflow.invoke",
      "sessions.invoke"
    ]);
    var pending = /* @__PURE__ */ new Map();
    var hostSeq = 0;
    var started = false;
    var ipcServer = null;
    function send(message) {
      process.stdout.write(JSON.stringify(message) + "\n");
    }
    function errorMessage(error) {
      return String((error === null || error === void 0 ? void 0 : error.message) || error);
    }
    function errorCode(error) {
      const code = error === null || error === void 0 ? void 0 : error.code;
      return typeof code === "string" && code ? code : "PLUGIN_ERROR";
    }
    function hostCall2(method, ...args) {
      const params = args[0];
      if (ipcServer && ipcServer.isReady) {
        return ipcServer.sendRequest(method, params !== null && params !== void 0 ? params : {});
      }
      const id = "host-" + ++hostSeq;
      return new Promise((resolve, reject) => {
        pending.set(id, { resolve, reject });
        send({ jsonrpc: "2.0", id, method, params: params !== null && params !== void 0 ? params : {} });
      });
    }
    function emit(name, payload = null, rawPayload) {
      if (ipcServer && ipcServer.isReady) {
        ipcServer.sendEvent(name, payload, rawPayload);
        return;
      }
      send({ jsonrpc: "2.0", method: "plugin.event", params: { name, payload } });
    }
    function emitWorkflowEvent(turnId, event) {
      emit("workflow.event", { turnId, ...event });
    }
    function createEventCoalescer(options) {
      var _a;
      return new ipc_js_1.CoalescedEventSender({
        windowMs: options === null || options === void 0 ? void 0 : options.windowMs,
        merge: options === null || options === void 0 ? void 0 : options.merge,
        send: (_a = options === null || options === void 0 ? void 0 : options.send) !== null && _a !== void 0 ? _a : (name, payload, rawPayload) => emit(name, payload, rawPayload)
      });
    }
    function log(message) {
      process.stderr.write("[plugin] " + message + "\n");
    }
    function resolveHandlerInvocation(method, params, handlers) {
      if (typeof params.handler === "string") {
        const handler = handlers[params.handler];
        if (typeof handler !== "function") {
          const err2 = new Error(params.handler);
          err2.code = "HANDLER_NOT_FOUND";
          throw err2;
        }
        const args = params.args && typeof params.args === "object" && !Array.isArray(params.args) ? params.args : {};
        return { handler, args };
      }
      if (SUPPORTED_METHODS.has(method)) {
        const err2 = new Error("");
        err2.code = "HANDLER_NOT_FOUND";
        throw err2;
      }
      const direct = handlers[method];
      if (typeof direct === "function") {
        return { handler: direct, args: params };
      }
      const err = new Error(method);
      err.code = "METHOD_UNKNOWN";
      throw err;
    }
    function handleRequest(id, method, params, handlers) {
      let invocation;
      try {
        invocation = resolveHandlerInvocation(method, params, handlers);
      } catch (error) {
        send({
          jsonrpc: "2.0",
          id,
          error: {
            code: errorCode(error),
            message: error instanceof Error ? error.message : errorMessage(error)
          }
        });
        return;
      }
      Promise.resolve().then(() => invocation.handler(invocation.args)).then(async (result) => {
        if (method === "workflow.invoke" && (0, ipc_js_1.isAsyncIterable)(result)) {
          const turnId = typeof invocation.args.turnId === "string" ? invocation.args.turnId : "";
          const iterator = result[Symbol.asyncIterator]();
          while (true) {
            const step = await iterator.next();
            if (step.done) {
              send({
                jsonrpc: "2.0",
                id,
                result: step.value === void 0 ? null : step.value
              });
              return;
            }
            const item = step.value;
            if (item !== null && typeof item === "object" && !Array.isArray(item)) {
              emitWorkflowEvent(turnId, item);
            }
          }
        }
        send({ jsonrpc: "2.0", id, result: result === void 0 ? null : result });
      }).catch((error) => send({
        jsonrpc: "2.0",
        id,
        error: { code: errorCode(error), message: errorMessage(error) }
      }));
    }
    function handleResponse(message) {
      const id = String(message.id);
      const waiter = pending.get(id);
      if (!waiter)
        return;
      pending.delete(id);
      if (message.error) {
        const error = new Error(message.error.message || "host error");
        error.code = message.error.code || "HOST_ERROR";
        waiter.reject(error);
      } else {
        waiter.resolve(message.result === void 0 ? null : message.result);
      }
    }
    function definePlugin2(definition) {
      if (started)
        throw new Error("definePlugin \u53EA\u80FD\u8C03\u7528\u4E00\u6B21");
      started = true;
      const handlers = definition.handlers;
      const socketPath = process.env.AICODE_IPC_SOCKET;
      const token = process.env.AICODE_IPC_TOKEN;
      if (socketPath && token) {
        const server = new ipc_js_1.PluginIpcServer({
          socketPath,
          token,
          onRequest: (method, params, context) => {
            const invocation = resolveHandlerInvocation(method, params, handlers);
            return invocation.handler(invocation.args, context);
          },
          onError: (error) => log("IPC \u9519\u8BEF: " + errorMessage(error))
        });
        ipcServer = server;
        void server.start().then(() => {
          if (ipcServer !== server)
            return;
          send({ jsonrpc: "2.0", method: "ipc.ready", params: { socket: socketPath } });
        }).catch((error) => {
          if (ipcServer === server)
            ipcServer = null;
          log("IPC \u542F\u52A8\u5931\u8D25: " + errorMessage(error));
        });
      }
      const rl = (0, readline_1.createInterface)({ input: process.stdin });
      rl.on("line", (line) => {
        var _a;
        if (!line.trim())
          return;
        let message;
        try {
          message = JSON.parse(line);
        } catch {
          return;
        }
        if (message.method && message.id !== void 0) {
          handleRequest(message.id, message.method, (_a = message.params) !== null && _a !== void 0 ? _a : {}, handlers);
        } else if (message.method) {
          return;
        } else if (message.id !== void 0) {
          handleResponse(message);
        }
      });
      rl.on("close", () => {
        if (ipcServer) {
          const server = ipcServer;
          ipcServer = null;
          void server.close().catch(() => void 0);
        }
      });
    }
  }
});

// src/index.ts
var import_plugin_sdk = __toESM(require_dist());

// src/runtime.ts
var import_node_crypto3 = require("node:crypto");

// src/types.ts
var UpstreamError = class extends Error {
  status;
  type;
  detail;
  constructor(message, status, type, detail) {
    super(message);
    this.name = "UpstreamError";
    this.status = status;
    this.type = type;
    this.detail = detail;
  }
  /** The name of the config field the server rejected, when it named one. */
  get parameter() {
    const p = this.detail && this.detail.parameter;
    return typeof p === "string" ? p : null;
  }
};
var DEFAULT_CONFIG = {
  upstream: "https://mmsp.example.com/api/v1",
  port: 8791,
  host: "127.0.0.1",
  autoStart: true,
  thinking: "auto",
  reasoningField: "reasoning_content",
  replayThinking: true,
  temperature: "drop",
  maxTokensCap: 8192,
  extraHeaders: {},
  timeoutMs: 18e4,
  modelsCacheMs: 3e5
};
var SECRET_KEY = "mmsp-credentials";

// src/stream.ts
var import_node_util = require("node:util");
var StreamProtocolError = class extends Error {
  constructor() {
    super("Invalid MMSP stream protocol");
    this.name = "StreamProtocolError";
  }
};
var EmptyResponseError = class extends Error {
  constructor() {
    super("MMSP returned no user-visible response");
    this.name = "EmptyResponseError";
  }
};
var ALLOWED_FINISH_REASONS = /* @__PURE__ */ new Set(["stop", "length", "tool_call", "unknown"]);
var MAX_STREAM_BYTES = 32 * 1024 * 1024;
function isRecord(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
function cloneItem(item) {
  return JSON.parse(JSON.stringify(item));
}
function validTokenCount(value) {
  return value === null || typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}
function validateUsage(value) {
  if (!isRecord(value) || !["cached_tokens", "prompt_tokens", "thoughts_tokens", "response_tokens"].every((key) => key in value)) {
    throw new StreamProtocolError();
  }
  const usage = {};
  for (const key of ["cached_tokens", "prompt_tokens", "thoughts_tokens", "response_tokens"]) {
    if (!validTokenCount(value[key])) throw new StreamProtocolError();
    usage[key] = value[key];
  }
  return usage;
}
function jsonSize(value) {
  try {
    return Buffer.byteLength(JSON.stringify(value), "utf8");
  } catch {
    throw new StreamProtocolError();
  }
}
function binaryBytes(value) {
  if (Buffer.isBuffer(value)) return value;
  if (typeof value === "string" && /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)) {
    return Buffer.from(value, "base64");
  }
  if (!isRecord(value) || value.type !== "Buffer" || !Array.isArray(value.data)) return null;
  if (value.data.some((byte) => !Number.isSafeInteger(byte) || byte < 0 || byte > 255)) return null;
  return Buffer.from(value.data);
}
function toOpenAiUsage(usage) {
  if (!isRecord(usage)) throw new StreamProtocolError();
  const cached = typeof usage.cached_tokens === "number" ? usage.cached_tokens : 0;
  const prompt = typeof usage.prompt_tokens === "number" ? usage.prompt_tokens : 0;
  const thoughts = typeof usage.thoughts_tokens === "number" ? usage.thoughts_tokens : 0;
  const response = typeof usage.response_tokens === "number" ? usage.response_tokens : 0;
  const input = cached + prompt;
  const output = thoughts + response;
  if (!Number.isSafeInteger(input) || !Number.isSafeInteger(output) || !Number.isSafeInteger(input + output)) throw new StreamProtocolError();
  return {
    prompt_tokens: input,
    completion_tokens: output,
    total_tokens: input + output,
    prompt_tokens_details: { cached_tokens: cached },
    completion_tokens_details: { reasoning_tokens: thoughts }
  };
}
function toFinishReason(reason, toolCalls) {
  if (reason === "length") return "length";
  if (toolCalls > 0) return "tool_calls";
  return "stop";
}
var TurnTranslator = class {
  constructor(model, reasoningField, options = {}) {
    this.model = model;
    this.reasoningField = reasoningField;
    this.id = options.id ?? `chatcmpl-${Math.random().toString(36).slice(2)}${Date.now().toString(36)}`;
    this.created = options.created ?? Math.floor(Date.now() / 1e3);
    this.maxBytes = Math.min(MAX_STREAM_BYTES, options.maxBytes ?? MAX_STREAM_BYTES);
    if (!Number.isSafeInteger(this.maxBytes) || this.maxBytes < 1) throw new RangeError("maxBytes must be a positive integer");
  }
  id;
  created;
  text = "";
  reasoning = "";
  toolCalls = [];
  items = [];
  media = [];
  finishReason = null;
  usage = null;
  openGroup = null;
  stopped = false;
  rejectedEmpty = false;
  cumulativeBytes = 0;
  maxBytes;
  chunk(delta, finishReason = null) {
    return {
      id: this.id,
      object: "chat.completion.chunk",
      created: this.created,
      model: this.model,
      choices: [{ index: 0, delta, finish_reason: finishReason, logprobs: null }]
    };
  }
  reasoningDelta(thinking) {
    if (this.reasoningField === "reasoning") return { reasoning: thinking };
    if (this.reasoningField === "both") return { reasoning_content: thinking, reasoning: thinking };
    return { reasoning_content: thinking };
  }
  push(event) {
    if (this.stopped || !isRecord(event) || event.role !== "assistant" || !Array.isArray(event.content_items)) {
      throw new StreamProtocolError();
    }
    this.cumulativeBytes += jsonSize(event);
    if (this.cumulativeBytes > this.maxBytes) throw new StreamProtocolError();
    if (event.event_type === "stop") return this.pushStop(event);
    if (event.event_type !== "delta" || event.usage_metadata !== null || event.finish_reason !== null || event.content_items.length !== 1) {
      throw new StreamProtocolError();
    }
    const contentItems2 = event.content_items;
    const raw = contentItems2[0];
    if (!isRecord(raw) || typeof raw.type !== "string") throw new StreamProtocolError();
    const match = /^(text|thinking|tool_call|inline_thinking)\.(delta|done)$/.exec(raw.type);
    if (!match) throw new StreamProtocolError();
    const kind = match[1];
    const isDone = match[2] === "done";
    if (!isDone) return this.pushFragment(raw, kind);
    return this.closeGroup(raw, kind);
  }
  pushFragment(item, kind) {
    if (!this.openGroup) {
      this.openGroup = { kind, fragments: "", name: "", toolCallId: "", fidelitySeen: false };
    } else if (this.openGroup.kind !== kind) {
      throw new StreamProtocolError();
    }
    const group = this.openGroup;
    this.captureFidelity(group, item);
    if (kind === "text") {
      if (typeof item.text !== "string") throw new StreamProtocolError();
      group.fragments += item.text;
      this.text += item.text;
      return item.text ? [this.chunk({ content: item.text })] : [];
    }
    if (kind === "thinking") {
      if (typeof item.thinking !== "string") throw new StreamProtocolError();
      group.fragments += item.thinking;
      this.reasoning += item.thinking;
      return item.thinking ? [this.chunk(this.reasoningDelta(item.thinking))] : [];
    }
    if (kind === "inline_thinking") {
      const data = binaryBytes(item.data);
      if (!data || typeof item.mime_type !== "string") throw new StreamProtocolError();
      if (group.mimeType !== void 0 && group.mimeType !== item.mime_type) throw new StreamProtocolError();
      group.mimeType = item.mime_type;
      group.fragments += data.toString("latin1");
      return [];
    }
    if (typeof item.arguments !== "string" || typeof item.name !== "string" || typeof item.tool_call_id !== "string") {
      throw new StreamProtocolError();
    }
    if (!group.toolCallId) {
      if (!item.name || !item.tool_call_id) throw new StreamProtocolError();
      group.name = item.name;
      group.toolCallId = item.tool_call_id;
    } else if (item.name !== "" || item.tool_call_id !== "") {
      throw new StreamProtocolError();
    }
    group.fragments += item.arguments;
    return [];
  }
  captureFidelity(group, item) {
    if (!Object.hasOwn(item, "fidelity")) return;
    const fidelity = item.fidelity;
    if (!isRecord(fidelity) || Object.keys(fidelity).length === 0 || group.fidelitySeen) throw new StreamProtocolError();
    group.fidelity = fidelity;
    group.fidelitySeen = true;
  }
  closeGroup(item, kind) {
    const group = this.openGroup;
    if (!group || group.kind !== kind) throw new StreamProtocolError();
    if (group.fidelitySeen !== Object.hasOwn(item, "fidelity")) throw new StreamProtocolError();
    if (group.fidelitySeen && !(0, import_node_util.isDeepStrictEqual)(group.fidelity, item.fidelity)) throw new StreamProtocolError();
    let chunks = [];
    if (kind === "text") {
      if (typeof item.text !== "string" || item.text !== group.fragments) throw new StreamProtocolError();
    } else if (kind === "thinking") {
      if (typeof item.thinking !== "string" || item.thinking !== group.fragments) throw new StreamProtocolError();
    } else if (kind === "inline_thinking") {
      const data = binaryBytes(item.data);
      if (!data || typeof item.mime_type !== "string" || item.mime_type !== group.mimeType || data.toString("latin1") !== group.fragments) throw new StreamProtocolError();
    } else {
      if (typeof item.name !== "string" || item.name !== group.name || typeof item.tool_call_id !== "string" || item.tool_call_id !== group.toolCallId || typeof item.arguments !== "string" || item.arguments !== group.fragments) throw new StreamProtocolError();
      let parsed;
      try {
        parsed = JSON.parse(item.arguments);
      } catch {
        throw new StreamProtocolError();
      }
      if (!isRecord(parsed)) throw new StreamProtocolError();
      if (this.toolCalls.some((existing) => existing.id === group.toolCallId)) throw new StreamProtocolError();
      const call = { id: group.toolCallId, name: group.name, arguments: item.arguments };
      this.toolCalls.push(call);
      chunks = [this.chunk({ tool_calls: [{
        index: this.toolCalls.length - 1,
        id: call.id,
        type: "function",
        function: { name: call.name, arguments: call.arguments }
      }] })];
    }
    this.items.push(cloneItem(item));
    this.openGroup = null;
    return chunks;
  }
  pushStop(event) {
    const contentItems2 = event.content_items;
    if (contentItems2.length !== 0 || this.openGroup || typeof event.finish_reason !== "string" || !ALLOWED_FINISH_REASONS.has(event.finish_reason)) throw new StreamProtocolError();
    const usage = validateUsage(event.usage_metadata);
    if (this.text.length === 0 && this.toolCalls.length === 0) {
      this.stopped = true;
      this.rejectedEmpty = true;
      throw new EmptyResponseError();
    }
    this.finishReason = event.finish_reason;
    this.usage = usage;
    this.stopped = true;
    return [this.chunk({}, toFinishReason(this.finishReason, this.toolCalls.length))];
  }
  result() {
    if (this.rejectedEmpty) throw new EmptyResponseError();
    if (!this.stopped || !this.finishReason || !this.usage) throw new StreamProtocolError();
    return {
      id: this.id,
      model: this.model,
      created: this.created,
      text: this.text,
      reasoning: this.reasoning,
      toolCalls: this.toolCalls.map((call) => ({ ...call })),
      finishReason: toFinishReason(this.finishReason, this.toolCalls.length),
      usage: toOpenAiUsage(this.usage),
      items: this.items.map(cloneItem),
      media: this.media.map((item) => ({ ...item })),
      empty: false
    };
  }
  usageChunk() {
    const result = this.result();
    return {
      id: this.id,
      object: "chat.completion.chunk",
      created: this.created,
      model: this.model,
      choices: [],
      usage: result.usage
    };
  }
  toCompletion() {
    const result = this.result();
    const message = {
      role: "assistant",
      content: result.text || null
    };
    if (result.reasoning) {
      if (this.reasoningField === "reasoning") message.reasoning = result.reasoning;
      else if (this.reasoningField === "both") {
        message.reasoning_content = result.reasoning;
        message.reasoning = result.reasoning;
      } else message.reasoning_content = result.reasoning;
    }
    if (result.toolCalls.length > 0) {
      message.tool_calls = result.toolCalls.map((call) => ({
        id: call.id,
        type: "function",
        function: { name: call.name, arguments: call.arguments }
      }));
    }
    if (result.media.length > 0) message.mmsp_media = result.media;
    return {
      id: result.id,
      object: "chat.completion",
      created: result.created,
      model: result.model,
      choices: [{ index: 0, message, finish_reason: result.finishReason, logprobs: null }],
      usage: result.usage
    };
  }
};

// src/bridge-server.ts
var import_node_http = __toESM(require("node:http"));
var import_node_crypto2 = require("node:crypto");
var import_node_events = require("node:events");

// src/fidelity.ts
var import_node_crypto = require("node:crypto");
var DEFAULT_MAX_ENTRIES = 512;
var DEFAULT_MAX_BYTES = 32 * 1024 * 1024;
var DEFAULT_TTL_MS = 6 * 60 * 60 * 1e3;
function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value !== null && typeof value === "object") {
    const record2 = value;
    return Object.fromEntries(Object.keys(record2).sort().map((key) => [key, canonical(record2[key])]));
  }
  return value;
}
function digest(value) {
  return (0, import_node_crypto.createHash)("sha256").update(JSON.stringify(canonical(value))).digest("hex");
}
function fidelityContextKey(messages, systemPrompt = "") {
  return digest([systemPrompt, messages]);
}
function defaultNames(items) {
  return items.flatMap((item) => item.type === "tool_call.done" && typeof item.name === "string" ? [item.name] : []);
}
function hasReplayData(items) {
  return items.some((item) => Object.hasOwn(item, "fidelity") || item.type === "thinking.done" || item.type === "inline_thinking.done");
}
function cloneItems(items) {
  const cloned = JSON.parse(JSON.stringify(items));
  if (!Array.isArray(cloned)) throw new TypeError("Invalid fidelity cache entry");
  return cloned;
}
function entryBytes(items) {
  return Buffer.byteLength(JSON.stringify(items), "utf8");
}
function turnKey(model, text, toolCallIds, args, scope = "", names = [], historyKey = "") {
  return digest([scope, model, text, toolCallIds, names, args, historyKey]);
}
var FidelityStore = class {
  entries = /* @__PURE__ */ new Map();
  totalBytes = 0;
  maxEntries;
  maxBytes;
  ttlMs;
  now;
  constructor(options = DEFAULT_MAX_ENTRIES) {
    const parsed = typeof options === "number" ? { maxEntries: options } : options;
    const maxEntries = parsed.maxEntries ?? DEFAULT_MAX_ENTRIES;
    const maxBytes = parsed.maxBytes ?? DEFAULT_MAX_BYTES;
    const ttlMs = parsed.ttlMs ?? DEFAULT_TTL_MS;
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 0 || !Number.isSafeInteger(maxBytes) || maxBytes < 0 || !Number.isFinite(ttlMs) || ttlMs < 0 || parsed.now !== void 0 && typeof parsed.now !== "function") {
      throw new RangeError("Invalid fidelity cache limits");
    }
    this.maxEntries = maxEntries;
    this.maxBytes = maxBytes;
    this.ttlMs = ttlMs;
    this.now = parsed.now ?? Date.now;
  }
  remember(model, text, toolCallIds, args, items, scope, names, historyKey) {
    if (!scope || !hasReplayData(items) || this.maxEntries === 0 || this.maxBytes === 0 || this.ttlMs === 0) return;
    const safeItems = cloneItems(items);
    const bytes = entryBytes(safeItems);
    if (bytes > this.maxBytes) return;
    const key = turnKey(model, text, toolCallIds, args, scope, names ?? defaultNames(items), historyKey);
    this.purgeExpired();
    this.remove(key);
    this.entries.set(key, { items: safeItems, expiresAt: this.now() + this.ttlMs, bytes });
    this.totalBytes += bytes;
    while (this.entries.size > this.maxEntries || this.totalBytes > this.maxBytes) {
      const oldest = this.entries.keys().next();
      if (oldest.done) break;
      this.remove(oldest.value);
    }
  }
  exact(model, text, toolCallIds, args, scope, names = [], historyKey) {
    if (!scope) return null;
    this.purgeExpired();
    const entry = this.entries.get(turnKey(model, text, toolCallIds, args, scope, names, historyKey));
    return entry ? cloneItems(entry.items) : null;
  }
  get size() {
    this.purgeExpired();
    return this.entries.size;
  }
  clear() {
    this.entries.clear();
    this.totalBytes = 0;
  }
  purgeExpired() {
    const now = this.now();
    for (const [key, entry] of this.entries) {
      if (entry.expiresAt <= now) this.remove(key);
    }
  }
  remove(key) {
    const entry = this.entries.get(key);
    if (!entry) return;
    this.entries.delete(key);
    this.totalBytes -= entry.bytes;
  }
};

// src/mmsp-client.ts
function record(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
function nonChatModelKind(model) {
  const id = model.trim().toLowerCase();
  if (/(?:^|[-/_])asr(?:$|[-/_])|transcribe/i.test(id)) return "speech recognition (ASR)";
  if (/(?:^|[-/_])tts(?:$|[-/_])|speech/i.test(id)) return "speech synthesis (TTS)";
  if (/embedding/i.test(id)) return "embedding";
  if (/(?:^|[-/_])(?:search|fetch)(?:$|[-/_])/i.test(id)) return "web search/fetch tool";
  if (/nano-banana|(?:^|[-/_])image(?:$|[-/_])|seedream/i.test(id)) return "image generation";
  if (/gemini-omni-1\.2-flash|(?:^|[-/_])video(?:$|[-/_])/i.test(id)) return "video generation";
  return null;
}
function normalizeBaseUrl(raw) {
  let url;
  if (!/^https?:\/\//i.test(raw.trim()) || /[?#\\\s]/.test(raw.trim())) throw new Error("Invalid MMSP Base URL");
  try {
    url = new URL(raw.trim());
  } catch {
    throw new Error("Invalid MMSP Base URL");
  }
  const loopback = ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname);
  if (!["https:", "http:"].includes(url.protocol) || url.protocol === "http:" && !loopback || url.username || url.password || url.search || url.hash) {
    throw new Error("MMSP Base URL requires HTTPS (HTTP only on loopback), without credentials, query or fragment");
  }
  url.pathname = url.pathname.replace(/\/+$/, "");
  if (/\/(stream|models|chat\/completions|responses)$/i.test(url.pathname)) {
    throw new Error("Enter the MMSP Base URL, not an inference or models route");
  }
  return url.toString().replace(/\/+$/, "");
}
function safeMessage(error, secrets = []) {
  let message = error instanceof Error ? error.message : "MMSP request failed";
  for (const key of secrets) {
    if (key) message = message.split(key).join("[redacted]");
  }
  return message.replace(/Bearer\s+\S+/gi, "Bearer [redacted]").replace(/[\r\n\x00-\x1f]+/g, " ").slice(0, 600);
}
function upstreamError(payload, status, apiKey) {
  const inner = record(payload) && "error" in payload ? payload.error : payload;
  const obj = record(inner) ? inner : {};
  const type = typeof obj.type === "string" && !obj.type.includes(apiKey) && /^[a-zA-Z0-9_.-]{1,80}$/.test(obj.type) ? obj.type : "UpstreamError";
  const message = typeof obj.message === "string" ? obj.message : typeof inner === "string" ? inner : `MMSP HTTP ${status ?? "stream"} error`;
  const detail = {};
  for (const key of ["code", "parameter"]) {
    if (typeof obj[key] === "string" && !obj[key].includes(apiKey) && /^[a-zA-Z0-9_.-]{1,80}$/.test(obj[key])) detail[key] = obj[key];
  }
  const ownStatus = typeof obj.status === "number" && Number.isInteger(obj.status) ? obj.status : null;
  return new UpstreamError(safeMessage(new Error(message), [apiKey]), status ?? ownStatus, type, detail);
}
async function readLimited(body, max) {
  if (!body) throw new Error("MMSP response body missing");
  const reader = body.getReader();
  const chunks = [];
  let size = 0;
  try {
    for (; ; ) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.length;
      if (size > max) throw new Error("MMSP response size limit exceeded");
      chunks.push(value);
    }
    return new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks));
  } finally {
    await reader.cancel().catch(() => void 0);
    reader.releaseLock();
  }
}
async function open(options, route, request) {
  const controller = new AbortController();
  const abort = () => controller.abort(options.signal?.reason ?? new Error("Request cancelled"));
  if (options.signal?.aborted) abort();
  else options.signal?.addEventListener("abort", abort, { once: true });
  const timeout = setTimeout(() => controller.abort(new Error("MMSP request timed out")), options.timeoutMs ?? 18e4);
  timeout.unref();
  const dispose = () => {
    clearTimeout(timeout);
    options.signal?.removeEventListener("abort", abort);
    controller.abort();
  };
  try {
    const response = await fetch(normalizeBaseUrl(options.baseUrl) + route, {
      method: request ? "POST" : "GET",
      headers: {
        Authorization: `Bearer ${options.apiKey}`,
        Accept: request ? "text/event-stream" : "application/json",
        ...request ? { "Content-Type": "application/json" } : {}
      },
      body: request ? JSON.stringify(request) : void 0,
      signal: controller.signal,
      redirect: "manual"
    });
    return { response, dispose, controller };
  } catch (error) {
    dispose();
    const reason = error instanceof Error && record(error.cause) ? error.cause.code : void 0;
    const prefix = typeof reason === "string" && /^(ECONNREFUSED|ECONNRESET|ENOTFOUND|EAI_AGAIN|ETIMEDOUT|UND_ERR_CONNECT_TIMEOUT|CERT_HAS_EXPIRED)$/.test(reason) ? `${reason}: ` : "";
    throw new Error(prefix + safeMessage(error, [options.apiKey]));
  }
}
async function* sseData(body, limit = 4 * 1024 * 1024) {
  const reader = body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let line = "";
  let data = [];
  let size = 0;
  let afterCR = false;
  let first = true;
  const takeLine = () => {
    if (!line) {
      const event = data.length ? data.join("\n") : void 0;
      data = [];
      size = 0;
      return event;
    }
    if (line.startsWith("data:")) {
      const value = line.slice(5).replace(/^ /, "");
      size += Buffer.byteLength(value) + 1;
      if (size > limit) throw new Error("SSE event size limit exceeded");
      data.push(value);
    }
    line = "";
    return void 0;
  };
  try {
    for (; ; ) {
      const next = await reader.read();
      let text = next.done ? decoder.decode() : decoder.decode(next.value, { stream: true });
      if (first && text) {
        first = false;
        text = text.replace(/^\uFEFF/, "");
      }
      for (const char of text) {
        if (afterCR && char === "\n") {
          afterCR = false;
          continue;
        }
        afterCR = char === "\r";
        if (char === "\r" || char === "\n") {
          const event = takeLine();
          if (event !== void 0) yield event;
        } else {
          line += char;
          if (line.length > limit) throw new Error("SSE line size limit exceeded");
        }
      }
      if (next.done) break;
    }
    if (line || data.length) throw new Error("Incomplete SSE event at end of stream");
  } finally {
    await reader.cancel().catch(() => void 0);
    reader.releaseLock();
  }
}
async function* streamResponse(body, options) {
  const { response, dispose, controller } = await open(options, "/stream", body);
  try {
    if (response.status !== 200) {
      const text = await readLimited(response.body, 65536);
      let payload;
      try {
        payload = JSON.parse(text);
      } catch {
        payload = {};
      }
      throw upstreamError(payload, response.status, options.apiKey);
    }
    if (!response.headers.get("content-type")?.toLowerCase().startsWith("text/event-stream") || !response.body) {
      throw new Error("MMSP response Content-Type must be text/event-stream");
    }
    options.onOpen?.();
    let stopped = false;
    for await (const data of sseData(response.body)) {
      if (data === "[DONE]") break;
      let value;
      try {
        value = JSON.parse(data);
      } catch {
        throw new Error("MMSP SSE event contains invalid JSON");
      }
      if (!record(value)) throw new Error("MMSP SSE event must be an object");
      if ("error" in value) throw upstreamError(value, null, options.apiKey);
      if (stopped) throw new Error("MMSP event received after stop");
      if (value.role !== "assistant" || !["delta", "stop"].includes(String(value.event_type)) || !Array.isArray(value.content_items)) {
        throw new Error("Invalid MMSP event structure");
      }
      stopped = value.event_type === "stop";
      yield value;
    }
    if (!stopped) throw new Error("MMSP stream ended before stop");
  } catch (error) {
    if (controller.signal.aborted) throw controller.signal.reason;
    throw error;
  } finally {
    dispose();
  }
}
async function listModels(options) {
  const { response, dispose, controller } = await open({ ...options, timeoutMs: Math.min(options.timeoutMs ?? 3e4, 3e4) }, "/models");
  try {
    const text = await readLimited(response.body, response.status === 200 ? 4 * 1024 * 1024 : 65536);
    let parsed;
    try {
      parsed = JSON.parse(text);
    } catch {
      if (response.status !== 200) throw upstreamError({}, response.status, options.apiKey);
      throw new Error("MMSP models HTTP 200: invalid JSON");
    }
    if (response.status !== 200) throw upstreamError(parsed, response.status, options.apiKey);
    if (!record(parsed) || !Array.isArray(parsed.data) || parsed.data.length > 2e3) throw new Error("Invalid MMSP model list");
    const ids = /* @__PURE__ */ new Set();
    const all = parsed.data.map((row) => {
      if (!record(row) || typeof row.id !== "string" || !row.id || row.id.length > 200 || ids.has(row.id)) throw new Error("Invalid MMSP model entry");
      ids.add(row.id);
      const model = { id: row.id, object: "model", created: typeof row.created === "number" && Number.isSafeInteger(row.created) ? row.created : 0, owned_by: typeof row.owned_by === "string" ? row.owned_by : "mmsp" };
      if (typeof row.context_window === "number" && Number.isSafeInteger(row.context_window) && row.context_window > 0) model.context_window = row.context_window;
      return model;
    });
    return all.filter((model) => nonChatModelKind(model.id) === null);
  } catch (error) {
    if (controller.signal.aborted) throw controller.signal.reason;
    throw error;
  } finally {
    dispose();
  }
}

// src/convert.ts
var BadRequest = class extends Error {
  constructor(message) {
    super(message);
    this.name = "BadRequest";
  }
};
var REASONING_LEVELS = {
  none: "none",
  minimal: "low",
  low: "low",
  medium: "medium",
  high: "high",
  xhigh: "xhigh",
  max: "max"
};
function isRecord2(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
function fail(message) {
  throw new BadRequest(message);
}
function isPartArray(value) {
  return Array.isArray(value);
}
function contentParts(value) {
  if (typeof value === "string") return value ? [value] : [];
  if (value === null || value === void 0) return [];
  if (!isPartArray(value)) fail("message content has an unsupported shape");
  for (const part of value) {
    if (!isRecord2(part)) fail("message content contains an invalid part");
  }
  return value;
}
function imageUrl(value) {
  const url = typeof value === "string" ? value : isRecord2(value) && typeof value.url === "string" ? value.url : "";
  if (/^https?:\/\//i.test(url)) {
    try {
      const parsed = new URL(url);
      if (parsed.hostname && !parsed.username && !parsed.password) return url;
    } catch {
      fail("image_url requires a valid HTTP(S) URL or image data URI");
    }
  }
  const dataUri = /^data:image\/[a-zA-Z0-9.+-]+;base64,([A-Za-z0-9+/]+={0,2})$/.exec(url);
  if (dataUri && dataUri[1].length % 4 === 0) return url;
  fail("image_url requires a valid HTTP(S) URL or image data URI");
}
function contentItems(value) {
  const items = [];
  for (const part of contentParts(value)) {
    if (typeof part === "string") {
      items.push({ type: "text.done", text: part });
      continue;
    }
    if (!isRecord2(part) || typeof part.type !== "string") fail("message content contains an invalid part");
    if (part.type === "text") {
      if (Object.keys(part).some((key) => key !== "type" && key !== "text")) fail("text content part has unsupported fields");
      if (typeof part.text !== "string") fail("text content must be a string");
      if (part.text.length > 0) items.push({ type: "text.done", text: part.text });
      continue;
    }
    if (part.type === "image_url") {
      if (Object.keys(part).some((key) => key !== "type" && key !== "image_url")) fail("image content part has unsupported fields");
      const imageValue = part.image_url;
      if (isRecord2(imageValue) && imageValue.detail !== void 0 && imageValue.detail !== "auto") {
        fail("non-default image detail is unsupported");
      }
      items.push({ type: "image_url.done", image_url: imageUrl(part.image_url) });
      continue;
    }
    fail("message content type is unsupported");
  }
  return items;
}
function parseToolArguments(value) {
  if (typeof value !== "string") fail("tool arguments must be a JSON object");
  let parsed;
  try {
    parsed = JSON.parse(value);
  } catch {
    fail("tool arguments must be valid JSON object text");
  }
  if (!isRecord2(parsed)) fail("tool arguments must encode a JSON object");
  return value;
}
function readToolCalls(value) {
  if (value === void 0) return [];
  if (!Array.isArray(value)) fail("assistant tool_calls must be an array");
  return value.map((candidate) => {
    if (!isRecord2(candidate) || !isRecord2(candidate.function)) fail("assistant tool call is invalid");
    if (Object.keys(candidate).some((key) => !["id", "type", "index", "function"].includes(key)) || Object.keys(candidate.function).some((key) => !["name", "arguments"].includes(key))) fail("assistant tool call contains unsupported fields");
    if (candidate.index !== void 0 && (!Number.isSafeInteger(candidate.index) || candidate.index < 0)) fail("tool call index is invalid");
    if (candidate.type !== void 0 && candidate.type !== "function") fail("only function tool calls are supported");
    if (typeof candidate.id !== "string" || !candidate.id) fail("tool call id is required");
    if (typeof candidate.function.name !== "string" || !candidate.function.name) fail("tool function name is required");
    parseToolArguments(candidate.function.arguments);
    return candidate;
  });
}
function schemaObject(value) {
  if (!isRecord2(value)) fail("tool schema must be an object");
  return value;
}
function readTools(request) {
  if (request.tools !== void 0 && request.functions !== void 0) fail("tools and legacy functions cannot be combined");
  const definitions = [];
  if (request.tools !== void 0) {
    if (!Array.isArray(request.tools)) fail("tools must be an array");
    for (const candidate of request.tools) {
      if (!isRecord2(candidate) || candidate.type !== "function" || !isRecord2(candidate.function)) {
        fail("only function tool schemas are supported");
      }
      if (Object.keys(candidate).some((key) => !["type", "function"].includes(key)) || Object.keys(candidate.function).some((key) => !["name", "description", "parameters", "strict"].includes(key))) {
        fail("tool schema contains unsupported fields");
      }
      if (candidate.function.strict === true) fail("strict function schemas are unsupported");
      definitions.push(candidate.function);
    }
  } else if (request.functions !== void 0) {
    if (!Array.isArray(request.functions)) fail("functions must be an array");
    for (const candidate of request.functions) {
      if (!isRecord2(candidate) || Object.keys(candidate).some((key) => !["name", "description", "parameters"].includes(key))) {
        fail("legacy function schema contains unsupported fields");
      }
      definitions.push(candidate);
    }
  }
  const names = /* @__PURE__ */ new Set();
  const tools = definitions.map((definition) => {
    if (!isRecord2(definition) || typeof definition.name !== "string" || !definition.name.trim()) fail("tool name is required");
    if (names.has(definition.name)) fail("tool names must be unique");
    names.add(definition.name);
    if (definition.description !== void 0 && typeof definition.description !== "string") fail("tool description must be a string");
    const parameters = definition.parameters === void 0 ? { type: "object", properties: {} } : schemaObject(definition.parameters);
    if (parameters.type !== void 0 && parameters.type !== "object") fail("tool parameters schema must describe an object");
    if (parameters.properties !== void 0 && !isRecord2(parameters.properties)) fail("tool schema properties must be an object");
    if (parameters.required !== void 0 && (!Array.isArray(parameters.required) || parameters.required.some((field) => typeof field !== "string"))) fail("tool schema required must be a string array");
    return {
      name: definition.name,
      description: typeof definition.description === "string" ? definition.description : "",
      parameters
    };
  });
  return tools.length > 0 ? tools : void 0;
}
function readToolChoice(request) {
  if (request.tool_choice !== void 0 && request.function_call !== void 0) fail("tool_choice and legacy function_call cannot be combined");
  const choice = request.tool_choice ?? request.function_call;
  if (choice === void 0) return void 0;
  if (choice === "auto" || choice === "required" || choice === "none") return choice;
  if (isRecord2(choice) && Object.keys(choice).length === 1 && isRecord2(choice.function) && Object.keys(choice.function).length === 1 && typeof choice.function.name === "string" && choice.function.name) {
    return [choice.function.name];
  }
  if (isRecord2(choice) && Object.keys(choice).length === 1 && typeof choice.name === "string" && choice.name) return [choice.name];
  fail("tool_choice is unsupported");
}
function readThinkingLevel(request, settings2) {
  let requestedLevel;
  if (request.reasoning_effort !== void 0) {
    if (typeof request.reasoning_effort !== "string") fail("reasoning_effort is invalid");
    requestedLevel = REASONING_LEVELS[request.reasoning_effort.toLowerCase()];
    if (requestedLevel === void 0) fail("reasoning_effort is unsupported");
  }
  if (request.thinking !== void 0) {
    if (!isRecord2(request.thinking) || typeof request.thinking.type !== "string" || Object.keys(request.thinking).some((key) => key !== "type")) fail("thinking is unsupported");
    if (request.thinking.type === "disabled") requestedLevel = "none";
    else if (request.thinking.type === "enabled") requestedLevel = "medium";
    else fail("thinking mode is unsupported");
  }
  return settings2.thinking === "off" ? "none" : requestedLevel;
}
function validateSampling(request) {
  const checks = [
    ["top_p", request.top_p, 1, 0, 1],
    ["presence_penalty", request.presence_penalty, 0, -2, 2],
    ["frequency_penalty", request.frequency_penalty, 0, -2, 2]
  ];
  for (const [name, value, neutral, min, max] of checks) {
    if (value === void 0 || value === neutral) continue;
    if (typeof value !== "number" || !Number.isFinite(value) || value < min || value > max) fail(`${name} is unsupported`);
    fail(`${name} is unsupported`);
  }
  if (request.stop !== void 0 && request.stop !== null && !(Array.isArray(request.stop) && request.stop.length === 0)) {
    fail("stop sequences are unsupported");
  }
  if (request.n !== void 0 && request.n !== 1) fail("n values other than 1 are unsupported");
  const extensions = [
    ["seed", request.seed, void 0],
    ["logit_bias", request.logit_bias, void 0],
    ["logprobs", request.logprobs, false],
    ["top_logprobs", request.top_logprobs, 0],
    ["parallel_tool_calls", request.parallel_tool_calls, true]
  ];
  for (const [name, value, neutral] of extensions) {
    if (name === "logit_bias" && isRecord2(value) && Object.keys(value).length === 0) continue;
    if (value !== void 0 && value !== neutral) fail(`${name} is unsupported`);
  }
}
function validateResponseFormat(value) {
  if (value === void 0) return;
  if (!isRecord2(value) || typeof value.type !== "string") fail("response_format is invalid");
  if (value.type !== "text") fail("response_format is unsupported by the MMSP bridge");
  if (Object.keys(value).some((key) => key !== "type")) fail("response_format options are unsupported");
}
function append(messages, role, items) {
  if (items.length === 0) return;
  const last = messages[messages.length - 1];
  if (last?.role === role) last.content_items.push(...items);
  else messages.push({ role, content_items: items });
}
function textOfSystem(value) {
  return contentItems(value).map((item) => {
    if (item.type !== "text.done") fail("system and developer messages support text only");
    return String(item.text);
  }).join("");
}
function safeCloneItem(item) {
  try {
    const cloned = JSON.parse(JSON.stringify(item));
    if (!isRecord2(cloned) || typeof cloned.type !== "string") fail("cached fidelity item is invalid");
    return cloned;
  } catch (error) {
    if (error instanceof BadRequest) throw error;
    fail("cached fidelity item is invalid");
  }
}
function buildRequest(request, options) {
  if (!isRecord2(request)) fail("request body must be an object");
  const model = typeof request.model === "string" ? request.model.trim() : "";
  if (!model) fail("model is required");
  const nonChatKind = nonChatModelKind(model);
  if (nonChatKind) {
    fail(`\u6A21\u578B "${model}" \u662F ${nonChatKind} \u4E13\u7528\u6A21\u578B\uFF0C\u4E0D\u652F\u6301 Chat Completions \u5BF9\u8BDD\uFF1B\u8BF7\u5207\u6362\u4E3A gemini-3.8-flash\u3001gemini-4-argon \u6216 deepseek-v4-pro \u7B49\u5BF9\u8BDD\u6A21\u578B`);
  }
  if (!Array.isArray(request.messages) || request.messages.length === 0) fail("messages must be a non-empty array");
  if (request.max_tokens !== void 0 && request.max_completion_tokens !== void 0 && request.max_tokens !== request.max_completion_tokens) fail("max_tokens and max_completion_tokens conflict");
  validateSampling(request);
  validateResponseFormat(request.response_format);
  if (request.reasoning_effort !== void 0 && request.thinking !== void 0) fail("reasoning_effort and thinking cannot be combined");
  for (const [field, value] of Object.entries(request)) {
    if (![
      "model",
      "messages",
      "stream",
      "stream_options",
      "tools",
      "functions",
      "tool_choice",
      "function_call",
      "max_tokens",
      "max_completion_tokens",
      "temperature",
      "top_p",
      "stop",
      "n",
      "reasoning_effort",
      "thinking",
      "response_format",
      "user",
      "metadata",
      "presence_penalty",
      "frequency_penalty",
      "seed",
      "logit_bias",
      "logprobs",
      "top_logprobs",
      "parallel_tool_calls"
    ].includes(field)) fail("request contains an unsupported field");
    if ((field === "user" || field === "metadata") && value !== void 0 && value !== null) fail(`${field} is unsupported`);
  }
  if (request.stream !== void 0 && typeof request.stream !== "boolean") fail("stream must be a boolean");
  if (request.stream_options !== void 0 && (!isRecord2(request.stream_options) || Object.keys(request.stream_options).some((key) => key !== "include_usage") || request.stream_options.include_usage !== void 0 && typeof request.stream_options.include_usage !== "boolean")) {
    fail("stream_options are unsupported");
  }
  if (isRecord2(request.stream_options) && request.stream_options.include_usage === true && request.stream !== true) {
    fail("include_usage requires streaming");
  }
  const tools = readTools(request);
  const choice = readToolChoice(request);
  const toolNames = new Set((tools ?? []).map((tool) => tool.name));
  if (choice !== void 0 && Array.isArray(choice) && choice.some((name) => !toolNames.has(name))) fail("tool_choice names an unknown tool");
  if (choice !== void 0 && !tools && (Array.isArray(choice) || choice === "required")) fail("tool_choice requires tools");
  const { config: settings2, store, sessionId, scope } = options;
  const messages = [];
  const systemParts = request.messages.filter((message) => isRecord2(message) && (message.role === "system" || message.role === "developer")).map((message) => textOfSystem(message.content));
  const systemPrompt = systemParts.filter((part) => part.length > 0).join("\n\n");
  const pendingCalls = /* @__PURE__ */ new Map();
  const seenCallIds = /* @__PURE__ */ new Set();
  const dropped = [];
  const optional = [];
  for (const candidate of request.messages) {
    if (!isRecord2(candidate) || typeof candidate.role !== "string") fail("message is invalid");
    const message = candidate;
    const role = message.role;
    const allowedFields = role === "assistant" ? /* @__PURE__ */ new Set(["role", "content", "tool_calls", "reasoning_content", "reasoning"]) : role === "tool" ? /* @__PURE__ */ new Set(["role", "content", "tool_call_id", "name"]) : role === "user" ? /* @__PURE__ */ new Set(["role", "content"]) : role === "system" || role === "developer" ? /* @__PURE__ */ new Set(["role", "content"]) : /* @__PURE__ */ new Set(["role"]);
    for (const [field, value] of Object.entries(candidate)) {
      if (!allowedFields.has(field) && value !== void 0 && value !== null) fail("message contains an unsupported field");
    }
    for (const field of ["refusal", "audio", "function_call", "annotations"]) {
      if (candidate[field] !== void 0 && candidate[field] !== null) fail("message contains an unsupported field");
    }
    if (role !== "tool" && message.name !== void 0) fail("message names are unsupported");
    if (role === "system" || role === "developer") continue;
    if (role === "tool") {
      if (typeof message.tool_call_id !== "string" || !message.tool_call_id) fail("tool result id is required");
      if (!pendingCalls.has(message.tool_call_id)) fail("tool result has no matching pending tool call");
      if (message.name !== void 0 && message.name !== pendingCalls.get(message.tool_call_id)) fail("tool result name does not match its tool call");
      const items = contentItems(message.content);
      const text = items.filter((item) => item.type === "text.done").map((item) => String(item.text)).join("");
      const images = items.filter((item) => item.type === "image_url.done").map((item) => String(item.image_url));
      append(messages, "user", [{
        type: "tool_result.done",
        text,
        tool_call_id: message.tool_call_id,
        ...images.length > 0 ? { images } : {}
      }]);
      pendingCalls.delete(message.tool_call_id);
      continue;
    }
    if (role !== "user" && role !== "assistant") fail("message role is unsupported");
    if (role === "user") {
      if (pendingCalls.size > 0) fail("tool results must follow their assistant tool calls");
      const items = contentItems(message.content);
      if (items.length === 0) fail("user message has no supported content");
      append(messages, "user", items);
      continue;
    }
    if (pendingCalls.size > 0) fail("tool results must follow their assistant tool calls");
    const baseItems = contentItems(message.content);
    const calls = readToolCalls(message.tool_calls);
    const ids = calls.map((call) => String(call.id));
    const args = calls.map((call) => String(call.function?.arguments));
    const names = calls.map((call) => String(call.function?.name));
    if (baseItems.some((item) => item.type === "image_url.done")) fail("assistant image output is unsupported");
    for (const id of ids) {
      if (seenCallIds.has(id)) fail("tool call id is duplicated");
      seenCallIds.add(id);
    }
    for (let index = 0; index < ids.length; index += 1) pendingCalls.set(ids[index], names[index]);
    const messageText = baseItems.filter((item) => item.type === "text.done").map((item) => String(item.text)).join("");
    const reasoningValues = [message.reasoning_content, message.reasoning].filter((value) => typeof value === "string" && value.length > 0);
    if (message.reasoning_content !== void 0 && typeof message.reasoning_content !== "string" || message.reasoning !== void 0 && typeof message.reasoning !== "string") fail("assistant reasoning must be text");
    if (reasoningValues.length > 1 && reasoningValues.some((value) => value !== reasoningValues[0])) {
      fail("assistant reasoning fields conflict");
    }
    let replay = null;
    if (baseItems.length === 0 && calls.length === 0 && !reasoningValues[0]) fail("assistant message has no supported content");
    if (settings2.replayThinking && scope) {
      replay = store.exact(model, messageText, ids, args, scope, names, fidelityContextKey(messages, systemPrompt));
    }
    if (replay) {
      const replayThinking = replay.filter((item) => item.type === "thinking.done").map((item) => String(item.thinking)).join("");
      if (reasoningValues[0] !== void 0 && reasoningValues[0] !== replayThinking) replay = null;
    }
    if (replay) {
      append(messages, "assistant", replay.map(safeCloneItem));
    } else {
      const generated = [];
      if (reasoningValues[0]) generated.push({ type: "thinking.done", thinking: reasoningValues[0] });
      generated.push(...baseItems, ...calls.map((call) => ({
        type: "tool_call.done",
        name: String(call.function?.name),
        arguments: String(call.function?.arguments),
        tool_call_id: String(call.id)
      })));
      append(messages, "assistant", generated);
    }
  }
  if (pendingCalls.size > 0) fail("assistant tool calls are missing tool results");
  if (messages.length === 0 || messages.every((message) => message.content_items.length === 0)) fail("request has no translatable messages");
  if (messages[0].role !== "user") fail("MMSP request history must begin with a user message");
  const mmspConfig = {};
  const set = (key, value) => {
    if (value === void 0) return;
    mmspConfig[key] = value;
    optional.push(key);
  };
  if (systemPrompt) mmspConfig.system_prompt = systemPrompt;
  const maxTokens = request.max_completion_tokens ?? request.max_tokens;
  if (maxTokens !== void 0) {
    if (typeof maxTokens !== "number" || !Number.isSafeInteger(maxTokens) || maxTokens < 1) fail("max_tokens must be a positive integer");
    const lifted = maxTokens < 512 ? 512 : maxTokens;
    set("max_tokens", settings2.maxTokensCap > 0 ? Math.min(lifted, settings2.maxTokensCap) : lifted);
  } else if (settings2.maxTokensCap > 0) {
    set("max_tokens", settings2.maxTokensCap);
  }
  if (request.temperature !== void 0) {
    if (typeof request.temperature !== "number" || !Number.isFinite(request.temperature) || request.temperature < 0 || request.temperature > 2) {
      fail("temperature is invalid");
    }
    if (settings2.temperature === "drop") dropped.push("temperature");
    else set("temperature", request.temperature);
  }
  if (tools) set("tools", tools);
  if (choice !== void 0 && (tools || choice === "auto" || choice === "none")) set("tool_choice", choice);
  const level = readThinkingLevel(request, settings2);
  if (level !== void 0) {
    set("thinking_level", level);
    if (level !== "none") set("thinking_summary", true);
  } else if (maxTokens !== void 0 && maxTokens <= 64) {
    set("thinking_level", "none");
  }
  if (sessionId) set("session_id", sessionId);
  return { model, messages, config: mmspConfig, dropped, optional };
}

// src/bridge-server.ts
function errorInfo(error) {
  const status = error instanceof BadRequest ? 400 : error instanceof UpstreamError && error.status && error.status >= 400 && error.status <= 599 ? error.status : 502;
  const code = error instanceof UpstreamError && typeof error.detail?.code === "string" ? error.detail.code : error instanceof BadRequest ? "invalid_request" : "upstream_error";
  return { status, code };
}
async function write(res, text, signal) {
  if (signal.aborted || res.destroyed) throw new Error("Request cancelled");
  if (!res.write(text)) await (0, import_node_events.once)(res, "drain", { signal });
}
async function readJson(req) {
  if (!/^application\/json(?:\s*;|$)/i.test(req.headers["content-type"] ?? "")) throw new BadRequest("Content-Type must be application/json");
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > 8 * 1024 * 1024) throw new BadRequest("Request body exceeds 8 MiB");
    chunks.push(chunk);
  }
  let parsed;
  try {
    parsed = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new BadRequest("Invalid JSON request");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new BadRequest("Request must be a JSON object");
  return parsed;
}
var BridgeServer = class {
  constructor(options) {
    this.options = options;
  }
  server = null;
  store = new FidelityStore();
  controllers = /* @__PURE__ */ new Set();
  total = 0;
  lastError = null;
  modelsCache = null;
  updating = false;
  successfulChats = 0;
  setUpdating(value) {
    if (value && this.controllers.size) throw new Error("\u5F53\u524D\u670D\u52A1\u6B63\u5728\u5904\u7406\u8BF7\u6C42\uFF0C\u8BF7\u5728\u5BF9\u8BDD\u7ED3\u675F\u540E\u518D\u4FDD\u5B58\u3002");
    this.updating = value;
  }
  reconfigure(options) {
    if (!this.updating || options.config.port !== this.options.config.port) throw new Error("Invalid listener transition");
    this.options = options;
    this.store.clear();
    this.modelsCache = null;
    this.total = this.successfulChats = 0;
    this.lastError = null;
  }
  get baseUrl() {
    return `http://127.0.0.1:${this.options.config.port}/v1`;
  }
  status() {
    return { running: Boolean(this.server?.listening), localBaseUrl: this.baseUrl, requests: this.total, successfulChats: this.successfulChats, active: this.controllers.size, lastError: this.lastError };
  }
  async start() {
    if (this.server) return;
    const server = import_node_http.default.createServer((req, res) => {
      void this.handle(req, res).catch(() => {
        if (!res.destroyed) res.destroy();
      });
    });
    server.requestTimeout = 3e4;
    server.headersTimeout = 15e3;
    server.keepAliveTimeout = 1e3;
    server.maxConnections = 32;
    server.on("clientError", (_error, socket) => {
      if (!socket.writable || socket.writableEnded) return socket.destroy();
      socket.once("error", () => socket.destroy());
      socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n");
    });
    server.listen(this.options.config.port, "127.0.0.1");
    try {
      await (0, import_node_events.once)(server, "listening");
    } catch (error) {
      server.close();
      throw error;
    }
    server.on("error", () => {
      this.lastError = "Local listener error";
    });
    this.server = server;
  }
  async stop() {
    for (const controller of this.controllers) controller.abort(new Error("Bridge stopped"));
    const server = this.server;
    this.server = null;
    this.store.clear();
    this.modelsCache = null;
    if (!server) return;
    await new Promise((resolve) => {
      server.close(() => resolve());
      server.closeAllConnections();
    });
  }
  callOptions(signal) {
    return { baseUrl: this.options.credentials.upstream, apiKey: this.options.credentials.apiKey, timeoutMs: this.options.config.timeoutMs, signal };
  }
  authorize(req) {
    const value = req.headers.authorization;
    if (typeof value !== "string") return false;
    const expected = Buffer.from(`Bearer ${this.options.localKey}`);
    const actual = Buffer.from(value);
    return expected.length === actual.length && (0, import_node_crypto2.timingSafeEqual)(expected, actual);
  }
  respondError(res, error, statusOverride) {
    if (res.destroyed || res.writableEnded) return;
    const { status, code } = errorInfo(error);
    const message = safeMessage(error, [this.options.credentials.apiKey, this.options.localKey]);
    this.lastError = error instanceof UpstreamError && error.status ? `HTTP ${error.status} \xB7 ${message}` : message;
    const json = JSON.stringify({ error: { message, type: status === 400 ? "invalid_request_error" : "api_error", code } });
    if (res.headersSent) {
      res.end(`data: ${json}

data: [DONE]

`);
    } else {
      res.writeHead(statusOverride ?? status, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
      res.end(json);
    }
  }
  async models(signal) {
    if (this.modelsCache && this.modelsCache.until > Date.now()) return structuredClone(this.modelsCache.value);
    const models = await listModels(this.callOptions(signal));
    if (!signal?.aborted) this.modelsCache = { value: models, until: Date.now() + this.options.config.modelsCacheMs };
    return structuredClone(models);
  }
  async handle(req, res) {
    res.setHeader("X-Content-Type-Options", "nosniff");
    if (this.updating) {
      res.writeHead(503, { "Retry-After": "2", "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: { message: "\u670D\u52A1\u6B63\u5728\u66F4\u65B0\uFF0C\u8BF7\u7A0D\u540E\u91CD\u8BD5\u3002" } }));
      req.resume();
      return;
    }
    if (!this.authorize(req)) {
      this.respondError(res, new Error("\u672C\u673A\u8FDE\u63A5\u5BC6\u94A5\u4E0D\u6B63\u786E\u3002\u8BF7\u5728\u63D2\u4EF6\u9875\u590D\u5236\u672C\u673A\u8FDE\u63A5\u5BC6\u94A5\uFF0C\u586B\u5165 AiCode \u4F9B\u5E94\u5546\u7684 API Key \u680F\u3002\u4E0A\u6E38 MMSP Key \u53EA\u586B\u5728\u63D2\u4EF6\u9875\u3002"), 401);
      req.resume();
      return;
    }
    const path = req.url?.split("?")[0];
    if (!(req.method === "GET" && path === "/v1/models" || req.method === "POST" && path === "/v1/chat/completions")) {
      this.respondError(res, new Error("Use /v1/models or /v1/chat/completions; Responses API is not supported"), 404);
      req.resume();
      return;
    }
    if (this.controllers.size >= 8) {
      res.setHeader("Retry-After", "2");
      this.respondError(res, new Error("Local bridge concurrency limit reached"), 503);
      req.resume();
      return;
    }
    const controller = new AbortController();
    this.controllers.add(controller);
    this.total++;
    const closed = () => controller.abort(new Error("Client disconnected"));
    res.once("close", closed);
    const cancelRead = () => {
      if (!req.complete) req.destroy(new Error("Request cancelled"));
    };
    controller.signal.addEventListener("abort", cancelRead, { once: true });
    const timeout = setTimeout(() => controller.abort(new Error("Bridge request timed out")), this.options.config.timeoutMs);
    timeout.unref();
    try {
      if (path === "/v1/models") {
        const models = await this.models(controller.signal);
        res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
        res.end(JSON.stringify({ object: "list", data: models }));
      } else {
        const body = await readJson(req);
        if (controller.signal.aborted) throw controller.signal.reason;
        const current = this.options;
        await this.chat(body, req, res, controller.signal);
        const markSent = () => {
          if (this.options === current) this.successfulChats++;
        };
        if (res.writableFinished) markSent();
        else if (!res.destroyed) res.once("finish", markSent);
      }
      this.lastError = null;
    } catch (error) {
      this.respondError(res, error);
    } finally {
      controller.abort();
      clearTimeout(timeout);
      controller.signal.removeEventListener("abort", cancelRead);
      res.removeListener("close", closed);
      this.controllers.delete(controller);
    }
  }
  async chat(body, req, res, signal) {
    if (body.stream !== void 0 && typeof body.stream !== "boolean") throw new BadRequest("stream must be a boolean");
    if (body.stream_options !== void 0 && (!body.stream_options || typeof body.stream_options !== "object" || Array.isArray(body.stream_options))) throw new BadRequest("stream_options must be an object");
    const session = req.headers["x-mmsp-session-id"] ?? req.headers["x-aicode-session-id"];
    if (session !== void 0 && (typeof session !== "string" || session.length > 256)) throw new BadRequest("Invalid session id");
    const scope = typeof session === "string" && session ? (0, import_node_crypto2.createHash)("sha256").update(JSON.stringify([this.options.credentials.upstream, this.options.credentials.apiKey, session])).digest("hex") : void 0;
    const built = buildRequest(body, { config: this.options.config, store: this.store, sessionId: scope, scope });
    const translator = new TurnTranslator(built.model, this.options.config.reasoningField);
    let endChunks = [];
    const toolChunks = [];
    const historyKey = fidelityContextKey(built.messages, built.config.system_prompt ?? "");
    const stream = body.stream === true;
    let heartbeat;
    const start = () => {
      if (res.headersSent) return;
      res.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8", "Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no" });
    };
    const upstream = this.callOptions(signal);
    if (stream) upstream.onOpen = () => {
      heartbeat = setInterval(() => {
        if (signal.aborted || res.destroyed || res.writableEnded) return;
        start();
        if (res.writableLength < 65536) res.write(": keep-alive\n\n");
      }, 1e4);
      heartbeat.unref();
    };
    try {
      for await (const event of streamResponse({ model: built.model, messages: built.messages, config: built.config }, upstream)) {
        const chunks = translator.push(event);
        if (event.event_type === "stop") {
          endChunks = chunks;
          continue;
        }
        if (!stream) continue;
        for (const chunk of chunks) {
          if (chunk.choices?.some((choice) => choice.delta?.tool_calls)) {
            toolChunks.push(chunk);
          } else {
            start();
            await write(res, `data: ${JSON.stringify(chunk)}

`, signal);
          }
        }
      }
      const result = translator.result();
      const names = result.toolCalls.map((call) => call.name);
      this.store.remember(result.model, result.text, result.toolCalls.map((call) => call.id), result.toolCalls.map((call) => call.arguments), result.items, scope, names, historyKey);
      if (stream) {
        start();
        for (const chunk of toolChunks) await write(res, `data: ${JSON.stringify(chunk)}

`, signal);
        for (const chunk of endChunks) await write(res, `data: ${JSON.stringify(chunk)}

`, signal);
        if (body.stream_options?.include_usage) await write(res, `data: ${JSON.stringify(translator.usageChunk())}

`, signal);
        res.end("data: [DONE]\n\n");
      } else {
        res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
        res.end(JSON.stringify(translator.toCompletion()));
      }
    } finally {
      if (heartbeat) clearInterval(heartbeat);
    }
  }
};

// src/runtime.ts
var CONFIG_PATH = "data://settings.json";
var LOCAL_KEY = "bridge-api-key";
var singleFields = ["upstream", "port", "autoStart", "timeoutMs", "maxTokensCap", "temperature"];
var itemFields = ["id", "name", "upstream", "port", "enabled", "timeoutMs", "maxTokensCap", "temperature"];
function object(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
function settings(config) {
  return {
    upstream: config.upstream,
    port: config.port,
    autoStart: config.autoStart,
    timeoutMs: config.timeoutMs,
    maxTokensCap: config.maxTokensCap,
    temperature: config.temperature
  };
}
function defaultEntry(config = DEFAULT_CONFIG) {
  return {
    id: "default",
    name: "\u9ED8\u8BA4\u4E0A\u6E38",
    upstream: config.upstream,
    port: config.port,
    enabled: true,
    timeoutMs: config.timeoutMs,
    maxTokensCap: config.maxTokensCap,
    temperature: config.temperature
  };
}
function toBridgeConfig(entry, autoStart) {
  return {
    ...DEFAULT_CONFIG,
    upstream: entry.upstream,
    port: entry.port,
    autoStart,
    timeoutMs: entry.timeoutMs,
    maxTokensCap: entry.maxTokensCap,
    temperature: entry.temperature
  };
}
function validateNumbers(value) {
  for (const [key, min, max] of [["port", 1024, 65535], ["timeoutMs", 1e4, 6e5], ["maxTokensCap", 0, 1e6]]) {
    if (typeof value[key] !== "number" || !Number.isSafeInteger(value[key]) || value[key] < min || value[key] > max) {
      throw new Error(`Invalid ${key}: ${min}\u2013${max}`);
    }
  }
}
function validateEntry(value, index) {
  if (!object(value)) throw new Error(`Invalid upstream entry at index ${index}`);
  if (Object.keys(value).some((key) => !itemFields.includes(key))) {
    throw new Error("Invalid upstream entry fields");
  }
  if (typeof value.id !== "string" || !/^[a-zA-Z0-9_-]{1,48}$/.test(value.id)) throw new Error("Invalid service identifier");
  const id = value.id;
  const name = typeof value.name === "string" && value.name.trim() ? value.name.trim().slice(0, 60) : `MMSP \u4E0A\u6E38 ${index + 1}`;
  if (typeof value.upstream !== "string") throw new Error("MMSP Base URL is required");
  validateNumbers(value);
  if (!["drop", "pass"].includes(String(value.temperature))) throw new Error("Invalid temperature option");
  const enabled = typeof value.enabled === "boolean" ? value.enabled : true;
  return {
    id,
    name,
    upstream: normalizeBaseUrl(value.upstream),
    port: value.port,
    enabled,
    timeoutMs: value.timeoutMs,
    maxTokensCap: value.maxTokensCap,
    temperature: value.temperature
  };
}
function parseSavedState(value) {
  if (!object(value)) throw new Error("Invalid settings fields");
  if (Array.isArray(value.upstreams)) {
    if (value.upstreams.length === 0 || value.upstreams.length > 32) {
      throw new Error("upstreams must contain 1\u201332 entries");
    }
    const autoStart = typeof value.autoStart === "boolean" ? value.autoStart : true;
    const ids = /* @__PURE__ */ new Set();
    const ports = /* @__PURE__ */ new Set();
    const upstreams = value.upstreams.map((item, idx) => {
      const entry = validateEntry(item, idx);
      if (ids.has(entry.id)) throw new Error(`Duplicate upstream id: ${entry.id}`);
      if (ports.has(entry.port)) throw new Error(`\u7AEF\u53E3 ${entry.port} \u5DF2\u88AB\u53E6\u4E00\u4E2A\u4E0A\u6E38\u5360\u7528\uFF0C\u8BF7\u4E3A\u6BCF\u4E2A\u4E0A\u6E38\u8BBE\u7F6E\u4E0D\u540C\u7AEF\u53E3`);
      ids.add(entry.id);
      ports.add(entry.port);
      return entry;
    });
    return { config: toBridgeConfig(upstreams[0], autoStart), upstreams };
  }
  const allowedKeys = /* @__PURE__ */ new Set([...singleFields, "upstreams"]);
  if (Object.keys(value).some((key) => !allowedKeys.has(key))) throw new Error("Invalid settings fields");
  if (typeof value.upstream !== "string") throw new Error("MMSP Base URL is required");
  validateNumbers(value);
  if (typeof value.autoStart !== "boolean" || !["drop", "pass"].includes(String(value.temperature))) {
    throw new Error("Invalid autoStart or temperature");
  }
  const config = { ...DEFAULT_CONFIG, ...value, upstream: normalizeBaseUrl(value.upstream) };
  return { config, upstreams: [defaultEntry(config)] };
}
var PluginRuntime = class {
  constructor(host, hostTimeoutMs = 1e4) {
    this.host = host;
    this.hostTimeoutMs = hostTimeoutMs;
  }
  config = { ...DEFAULT_CONFIG };
  upstreams = [defaultEntry(DEFAULT_CONFIG)];
  loaded = false;
  loadPromise = null;
  serial = Promise.resolve();
  bridges = /* @__PURE__ */ new Map();
  errors = /* @__PURE__ */ new Map();
  lastError = null;
  localKey = "";
  knownUpstreamKeys = /* @__PURE__ */ new Set();
  models = /* @__PURE__ */ new Map();
  verified = /* @__PURE__ */ new Map();
  slots = /* @__PURE__ */ new Map();
  closing = false;
  revision = "initial";
  saved = false;
  transportError = null;
  active = /* @__PURE__ */ new Map();
  async hostRequest(method, params) {
    if (this.transportError) throw this.transportError;
    const call = this.host;
    let timer;
    try {
      return await Promise.race([
        call(method, params),
        new Promise((_, reject) => {
          timer = setTimeout(() => {
            this.transportError = Object.assign(new Error(`\u5BBF\u4E3B\u8BF7\u6C42\u8D85\u65F6\uFF08${method}\uFF09\u3002\u8BF7\u505C\u7528\u518D\u542F\u7528 MMSP \u63D2\u4EF6\u3002`), { code: "HOST_TIMEOUT" });
            reject(this.transportError);
          }, this.hostTimeoutMs);
        })
      ]);
    } finally {
      if (timer) clearTimeout(timer);
    }
  }
  async load() {
    if (this.loaded) return;
    if (this.loadPromise) return this.loadPromise;
    this.loadPromise = (async () => {
      if ((await this.hostRequest("host.fs.stat", { path: CONFIG_PATH })).exists) {
        const file = await this.hostRequest("host.fs.read", { path: CONFIG_PATH });
        let data;
        try {
          data = JSON.parse(file.content);
        } catch {
          throw new Error("Stored MMSP settings are invalid; restore a valid settings file");
        }
        const parsed = parseSavedState(data);
        this.config = parsed.config;
        this.upstreams = parsed.upstreams;
        this.saved = true;
        if (object(data) && Array.isArray(data.upstreams)) {
          if (typeof data.revision === "string") this.revision = data.revision;
          this.saved = data.saved !== false;
          if (object(data.slots)) {
            for (const entry of this.upstreams) {
              if (!Object.hasOwn(data.slots, entry.id)) continue;
              const slot = data.slots[entry.id];
              if (typeof slot !== "string" || !/^mmsp-live-[a-f0-9]{32}$/.test(slot)) throw new Error("Invalid service key reference");
              this.slots.set(entry.id, slot);
            }
          }
        }
      }
      this.loaded = true;
    })().finally(() => {
      this.loadPromise = null;
    });
    return this.loadPromise;
  }
  parseSecretRecord(raw, expectedUpstream) {
    let value;
    try {
      value = JSON.parse(raw);
    } catch {
      throw new Error("Stored MMSP credential is invalid; save the API Key again");
    }
    if (!object(value) || typeof value.apiKey !== "string" || !value.apiKey || /[^\x21-\x7e]/.test(value.apiKey) || value.apiKey.length > 8192 || typeof value.upstream !== "string") {
      throw new Error("Stored MMSP credential is invalid");
    }
    if (this.knownUpstreamKeys.size >= 96) this.knownUpstreamKeys.delete(this.knownUpstreamKeys.values().next().value);
    this.knownUpstreamKeys.add(value.apiKey);
    if (normalizeBaseUrl(value.upstream) !== expectedUpstream) return null;
    return { apiKey: value.apiKey, upstream: expectedUpstream };
  }
  credentialKeys(id) {
    const key = this.slots.get(id);
    if (key) return [key];
    return id === "default" ? [SECRET_KEY, "mmsp-cred-default"] : [`mmsp-cred-${id}`];
  }
  async credentialsFor(entry, stage) {
    for (const key of stage ? [stage] : this.credentialKeys(entry.id)) {
      const record2 = await this.hostRequest("host.secrets.get", { key });
      if (!record2?.value) continue;
      const credentials = this.parseSecretRecord(record2.value, entry.upstream);
      if (credentials) return credentials;
    }
    return null;
  }
  async forgetSecret(key) {
    try {
      await this.hostRequest("host.secrets.delete", { key });
    } catch {
      process.stderr.write("[local.mmsp-bridge] Key cleanup failed\n");
    }
  }
  async key() {
    if (this.localKey) return this.localKey;
    const stored = await this.hostRequest("host.secrets.get", { key: LOCAL_KEY });
    if (stored?.value) {
      if (!/^[a-zA-Z0-9_-]{32,128}$/.test(stored.value)) throw new Error("Stored local bridge key is invalid");
      this.localKey = stored.value;
    } else {
      const key = (0, import_node_crypto3.randomBytes)(32).toString("base64url");
      await this.hostRequest("host.secrets.set", { key: LOCAL_KEY, value: key });
      this.localKey = key;
    }
    return this.localKey;
  }
  enqueue(work) {
    const task = this.serial.then(() => {
      if (this.closing) throw new Error("MMSP plugin is shutting down");
      return work();
    });
    this.serial = task.catch(() => void 0);
    return task;
  }
  resolveEntry(id) {
    if (typeof id === "string" && id.trim()) {
      const found = this.upstreams.find((item) => item.id === id.trim());
      if (!found) throw new Error(`\u672A\u627E\u5230\u4E0A\u6E38\u914D\u7F6E: ${id}`);
      return found;
    }
    return this.upstreams[0];
  }
  async status() {
    await this.load();
    const revision = this.revision;
    const upstreamStatuses = [];
    for (const entry of this.upstreams) {
      let configured = false;
      try {
        configured = Boolean(await this.credentialsFor(entry));
      } catch (error) {
        if (!(error instanceof Error && error.message.startsWith("Stored MMSP credential"))) throw error;
        this.errors.set(entry.id, "\u670D\u52A1\u5BC6\u94A5\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u586B\u5199\u3002");
      }
      const bridge = this.bridges.get(entry.id);
      const bStatus = bridge?.status() ?? {
        running: false,
        localBaseUrl: `http://127.0.0.1:${entry.port}/v1`,
        requests: 0,
        successfulChats: 0,
        active: 0,
        lastError: this.errors.get(entry.id) ?? null
      };
      upstreamStatuses.push({
        ...entry,
        running: bStatus.running,
        configured,
        localBaseUrl: bStatus.localBaseUrl,
        requests: bStatus.requests,
        active: bStatus.active,
        successfulChats: bStatus.successfulChats,
        modelCount: this.models.get(entry.id)?.length ?? null,
        verification: this.verified.get(entry.id) ?? null,
        lastError: this.errors.get(entry.id) ?? bStatus.lastError
      });
    }
    this.checkRevision(revision);
    const primary = upstreamStatuses[0];
    const anyRunning = upstreamStatuses.some((item) => item.running);
    const totalRequests = upstreamStatuses.reduce((sum, item) => sum + item.requests, 0);
    const totalActive = upstreamStatuses.reduce((sum, item) => sum + item.active, 0);
    return {
      running: anyRunning,
      localBaseUrl: primary.localBaseUrl,
      requests: totalRequests,
      active: totalActive,
      lastError: this.lastError ?? primary.lastError,
      configured: primary.configured,
      version: "1.2.0",
      revision: this.revision,
      saved: this.saved,
      transport: "ndjson",
      config: settings(this.config),
      upstreams: upstreamStatuses
    };
  }
  async stopOne(id) {
    const bridge = this.bridges.get(id);
    this.bridges.delete(id);
    if (bridge) await bridge.stop();
  }
  async stop(id) {
    for (const [key, task] of this.active) {
      if (!id || key === id) task.abort(new Error("MMSP bridge stopped"));
    }
    if (id) {
      await this.stopOne(id);
      return;
    }
    const runningIds = [...this.bridges.keys()];
    for (const key of runningIds) {
      await this.stopOne(key);
    }
  }
  async startEntry(entry, localKey) {
    if (this.bridges.get(entry.id)?.status().running) return;
    const credentials = await this.credentialsFor(entry);
    if (!credentials) throw new Error("\u8BF7\u4E3A\u5F53\u524D\u670D\u52A1\u5730\u5740\u4FDD\u5B58\u670D\u52A1\u5BC6\u94A5\uFF08API Key\uFF09\u540E\u518D\u542F\u52A8\u3002");
    await this.stopOne(entry.id);
    const bridge = new BridgeServer({
      config: toBridgeConfig(entry, this.config.autoStart),
      credentials,
      localKey
    });
    try {
      await bridge.start();
    } catch (error) {
      await bridge.stop();
      const msg = safeMessage(error, [credentials.apiKey, this.localKey]);
      this.errors.set(entry.id, msg);
      throw new Error(msg);
    }
    this.bridges.set(entry.id, bridge);
    this.errors.delete(entry.id);
  }
  async start(targetId) {
    await this.load();
    const localKey = await this.key();
    if (targetId) {
      const entry = this.resolveEntry(targetId);
      await this.startEntry(entry, localKey);
      this.lastError = null;
      return this.status();
    }
    let failure;
    for (const entry of this.upstreams) {
      if (!entry.enabled) continue;
      try {
        await this.startEntry(entry, localKey);
      } catch (error) {
        const message = safeMessage(error, [this.localKey, ...this.knownUpstreamKeys]);
        this.errors.set(entry.id, message);
        failure = new Error(message);
      }
    }
    if (failure && !this.bridges.size) throw failure;
    this.lastError = failure?.message ?? null;
    return this.status();
  }
  checkRevision(revision) {
    if (revision !== void 0 && revision !== this.revision) throw new Error("\u670D\u52A1\u914D\u7F6E\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u91CD\u65B0\u6253\u5F00\u914D\u7F6E\u9875\u540E\u518D\u64CD\u4F5C\u3002");
  }
  async persist(entries, autoStart, slots, saved = true) {
    if (this.closing) throw new Error("MMSP plugin is shutting down");
    const config = toBridgeConfig(entries[0], autoStart);
    const revision = (0, import_node_crypto3.randomBytes)(16).toString("hex");
    const payload = { ...settings(config), upstreams: entries, slots: Object.fromEntries(slots), revision, saved };
    const result = await this.hostRequest("host.fs.write", { path: CONFIG_PATH, content: JSON.stringify(payload) });
    if (result?.ok === false) throw new Error("\u914D\u7F6E\u5199\u5165\u5931\u8D25\uFF0C\u8BF7\u68C0\u67E5\u5B58\u50A8\u7A7A\u95F4\u3002");
    const previous = new Map(this.upstreams.map((item) => [item.id, item]));
    this.upstreams = entries.map((item) => {
      const prior = previous.get(item.id);
      return prior && JSON.stringify(item) === JSON.stringify(prior) && this.slots.get(item.id) === slots.get(item.id) ? prior : item;
    });
    this.config = config;
    this.slots.clear();
    for (const [id, slot] of slots) this.slots.set(id, slot);
    this.revision = revision;
    this.saved = saved;
    this.lastError = null;
  }
  clearEntry(id) {
    this.active.get(id)?.abort(new Error("\u670D\u52A1\u914D\u7F6E\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u91CD\u65B0\u68C0\u67E5\u3002"));
    this.models.delete(id);
    this.verified.delete(id);
    this.errors.delete(id);
  }
  async remove(args) {
    await this.load();
    this.checkRevision(args.revision);
    if (typeof args.id !== "string" || !args.id.trim()) throw new Error("\u8BF7\u9009\u62E9\u8981\u79FB\u9664\u7684\u670D\u52A1\u3002");
    const { id } = this.resolveEntry(args.id);
    const entries = this.upstreams.filter((item) => item.id !== id);
    const keys = this.credentialKeys(id);
    const slots = new Map(this.slots);
    slots.delete(id);
    const bridge = this.bridges.get(id);
    bridge?.setUpdating(true);
    try {
      await this.persist(entries.length ? entries : [defaultEntry()], this.config.autoStart, slots, !!entries.length);
      this.clearEntry(id);
      await this.stopOne(id);
      for (const key of keys) await this.forgetSecret(key);
    } finally {
      bridge?.setUpdating(false);
    }
    return this.status();
  }
  async reserve(entry, credentials, localKey, entries, auto) {
    const taken = new Set(entries.filter((e) => e.id !== entry.id).map((e) => e.port));
    const preferred = entry.port;
    for (let i = 0; i < (auto ? 96 : 1); i++) {
      const port = i === 0 ? preferred : DEFAULT_CONFIG.port + i - 1;
      if (taken.has(port) || i && port === preferred) continue;
      const config = toBridgeConfig({ ...entry, port }, this.config.autoStart);
      const bridge = new BridgeServer({ config, credentials, localKey });
      bridge.setUpdating(true);
      try {
        await bridge.start();
        entry.port = port;
        return bridge;
      } catch (error) {
        await bridge.stop();
        if (!auto || !object(error) || error.code !== "EADDRINUSE") throw error;
      }
    }
    throw new Error("\u6CA1\u6709\u7A7A\u95F2\u7AEF\u53E3\uFF0C\u8BF7\u5728\u9AD8\u7EA7\u8BBE\u7F6E\u4E2D\u66F4\u6362\u672C\u5730\u7AEF\u53E3\u3002");
  }
  async save(args, startAfter = false) {
    await this.load();
    const { activeId, autoPort, stagedKey, verify, revision, ...input } = args;
    this.checkRevision(revision);
    const { upstreams: entries, config } = parseSavedState(input);
    const entry = activeId === void 0 ? entries[0] : entries.find((e) => e.id === activeId);
    if (!entry) throw new Error("\u670D\u52A1\u4E0D\u5B58\u5728\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u3002");
    if (stagedKey !== void 0 && (typeof stagedKey !== "string" || !/^mmsp-stage-[a-f0-9]{32}$/.test(stagedKey))) throw new Error("\u4E34\u65F6\u5BC6\u94A5\u65E0\u6548\uFF0C\u8BF7\u91CD\u65B0\u586B\u5199\u3002");
    const stage = typeof stagedKey === "string" ? stagedKey : void 0;
    if (this.bridges.get(entry.id)?.status().active) throw new Error("\u5F53\u524D\u670D\u52A1\u6B63\u5728\u5904\u7406\u8BF7\u6C42\uFF0C\u8BF7\u5728\u5BF9\u8BDD\u7ED3\u675F\u540E\u518D\u4FDD\u5B58\u3002");
    const old = this.upstreams.find((e) => e.id === entry.id);
    if (activeId !== void 0 && this.saved) {
      const others = (list) => JSON.stringify(list.filter((e) => e.id !== activeId));
      if (others(entries) !== others(this.upstreams)) throw new Error("\u5176\u4ED6\u670D\u52A1\u914D\u7F6E\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u91CD\u65B0\u6253\u5F00\u914D\u7F6E\u9875\u3002");
    }
    const credentials = await this.credentialsFor(entry, stage);
    if ((startAfter || stage || activeId !== void 0) && !credentials) throw new Error("\u8BF7\u4E3A\u6B64\u670D\u52A1\u5730\u5740\u586B\u5199\u670D\u52A1\u5BC6\u94A5\uFF08API Key\uFF09\u3002");
    const slots = new Map(this.slots);
    const retired = [];
    const changed = /* @__PURE__ */ new Set([entry.id]);
    for (const prior of this.upstreams) {
      const next = entries.find((e) => e.id === prior.id);
      if (JSON.stringify(next) !== JSON.stringify(prior)) changed.add(prior.id);
      if (!next || next.upstream !== prior.upstream) {
        if (slots.has(prior.id)) retired.push(slots.get(prior.id));
        slots.delete(prior.id);
      }
    }
    const previous = this.bridges.get(entry.id);
    const reuse = !!previous && old?.port === entry.port;
    const localKey = startAfter || stage ? await this.key() : "";
    if (credentials && credentials.apiKey === localKey) throw new Error("\u8BF7\u586B\u5199\u670D\u52A1\u5546\u63D0\u4F9B\u7684\u5BC6\u94A5\uFF0C\u4E0D\u80FD\u4F7F\u7528 AiCode \u4E13\u7528\u5BC6\u94A5\u3002");
    const locked = [];
    let candidate;
    let freshSlot;
    let committed = false;
    try {
      if (startAfter && !reuse) candidate = await this.reserve(entry, credentials, localKey, entries, autoPort === true);
      const verification = startAfter && verify === true ? await this.probe(entry, credentials, true) : void 0;
      for (const id of changed) {
        const bridge = this.bridges.get(id);
        if (bridge) {
          bridge.setUpdating(true);
          locked.push(bridge);
        }
      }
      if (stage) {
        freshSlot = "mmsp-live-" + (0, import_node_crypto3.randomBytes)(16).toString("hex");
        const result = await this.hostRequest("host.secrets.set", { key: freshSlot, value: JSON.stringify(credentials) });
        if (result?.ok === false) throw new Error("\u670D\u52A1\u5BC6\u94A5\u5199\u5165\u5931\u8D25\u3002");
        retired.push(...this.credentialKeys(entry.id));
        slots.set(entry.id, freshSlot);
      }
      await this.persist(entries, config.autoStart, slots);
      committed = true;
      for (const id of changed) {
        this.clearEntry(id);
        if (startAfter && id === entry.id && reuse) {
          previous.reconfigure({ config: toBridgeConfig(entry, config.autoStart), credentials, localKey });
        } else await this.stopOne(id);
      }
      if (candidate) {
        this.bridges.set(entry.id, candidate);
        candidate.setUpdating(false);
      }
      for (const bridge of locked) bridge.setUpdating(false);
      if (verification) this.recordCheck(verification);
      for (const key of new Set(retired)) await this.forgetSecret(key);
      return { ...await this.status(), verification };
    } finally {
      if (!committed) {
        for (const bridge of locked) bridge.setUpdating(false);
        await candidate?.stop();
        if (freshSlot && !this.transportError) await this.forgetSecret(freshSlot);
      }
    }
  }
  async probe(entry, credentials, chat, requested) {
    if (this.closing || this.active.size >= 4 || this.active.has(entry.id)) throw new Error("\u670D\u52A1\u6B63\u5728\u68C0\u67E5\u4E2D\uFF0C\u8BF7\u7A0D\u540E\u91CD\u8BD5\u3002");
    const controller = new AbortController();
    this.active.set(entry.id, controller);
    const startedAt = Date.now();
    const options = { baseUrl: entry.upstream, apiKey: credentials.apiKey, signal: controller.signal };
    let phase = "\u6A21\u578B\u76EE\u5F55";
    try {
      const models = await listModels({ ...options, timeoutMs: Math.min(entry.timeoutMs, 15e3) });
      const result = { id: entry.id, name: entry.name, models, modelsCount: models.length };
      if (!chat) return { ...result, ok: false, model: "", latencyMs: Date.now() - startedAt };
      if (!models.length) throw new Error("\u6CA1\u6709\u53EF\u7528\u7684\u5BF9\u8BDD\u6A21\u578B\uFF0C\u8BF7\u68C0\u67E5\u8D26\u53F7\u6743\u9650\u3002");
      const model = typeof requested === "string" && requested.trim() ? requested.trim() : (models.find((m) => /(?:^|[-/])flash(?:$|-)/i.test(m.id)) ?? models[0]).id;
      if (!models.some((m) => m.id === model)) throw new Error("\u6240\u9009\u6A21\u578B\u4E0D\u5728\u76EE\u5F55\u4E2D\uFF0C\u8BF7\u91CD\u65B0\u9009\u62E9\u3002");
      phase = "\u5BF9\u8BDD\u6D4B\u8BD5";
      const translator = new TurnTranslator(model, DEFAULT_CONFIG.reasoningField);
      for await (const event of streamResponse({
        model,
        messages: [{ role: "user", content_items: [{ type: "text.done", text: "Reply with OK" }] }],
        config: { max_tokens: Math.min(entry.maxTokensCap || 512, 512), thinking_level: "none" }
      }, { ...options, timeoutMs: Math.min(entry.timeoutMs, 25e3) })) translator.push(event);
      if (!translator.result().text.trim()) throw new EmptyResponseError();
      return { ...result, ok: true, model, latencyMs: Date.now() - startedAt };
    } catch (error) {
      const http2 = error instanceof UpstreamError && error.status ? `HTTP ${error.status} \xB7 ` : "";
      const message = error instanceof EmptyResponseError ? "\u6A21\u578B\u6CA1\u6709\u8FD4\u56DE\u6B63\u6587\uFF0C\u8BF7\u68C0\u67E5\u8F93\u51FA\u4E0A\u9650\u6216\u66F4\u6362\u6A21\u578B\u3002" : safeMessage(error, [credentials.apiKey, this.localKey]);
      throw new Error(`${phase} \xB7 ${http2}${message}`);
    } finally {
      controller.abort();
      this.active.delete(entry.id);
    }
  }
  recordCheck(result) {
    this.models.set(result.id, result.models);
    this.errors.delete(result.id);
    if (result.ok) this.verified.set(result.id, { model: result.model, latencyMs: result.latencyMs, checkedAt: Date.now() });
  }
  async checkService(args, chat) {
    await this.load();
    this.checkRevision(args.revision);
    const entry = this.resolveEntry(args.id);
    const credentials = await this.credentialsFor(entry);
    if (!credentials) throw new Error("\u8BF7\u5148\u4FDD\u5B58\u670D\u52A1\u5BC6\u94A5\uFF08API Key\uFF09\u3002");
    if (entry !== this.resolveEntry(entry.id)) throw new Error("\u914D\u7F6E\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u91CD\u65B0\u68C0\u67E5\u3002");
    try {
      const result = await this.probe(entry, credentials, chat, args.model);
      if (entry !== this.resolveEntry(entry.id)) throw new Error("\u914D\u7F6E\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u91CD\u65B0\u68C0\u67E5\u3002");
      this.recordCheck(result);
      return chat ? result : { id: entry.id, name: entry.name, models: result.models };
    } catch (error) {
      if (entry === this.upstreams.find((e) => e.id === entry.id)) {
        this.verified.delete(entry.id);
        this.errors.set(entry.id, safeMessage(error, [credentials.apiKey, this.localKey]));
      }
      throw error;
    }
  }
  session(args) {
    if (!this.loaded || typeof args.url !== "string" || typeof args.sessionId !== "string" || !args.sessionId || args.sessionId.length > 256 || args.method !== "POST") return {};
    let url;
    try {
      url = new URL(args.url);
    } catch {
      return {};
    }
    const localHost = url.hostname === "127.0.0.1" || url.hostname === "localhost";
    const configuredPorts = new Set(this.upstreams.map((item) => String(item.port)));
    configuredPorts.add(String(this.config.port));
    if (url.protocol !== "http:" || !localHost || !configuredPorts.has(url.port) || url.pathname !== "/v1/chat/completions" || url.username || url.password || url.search || url.hash) return {};
    return { headers: { "X-MMSP-Session-Id": args.sessionId } };
  }
  report(error) {
    const code = object(error) && typeof error.code === "string" && /^[A-Z_]{1,64}$/.test(error.code) ? error.code : "PLUGIN_ERROR";
    const message = safeMessage(error, [this.localKey, ...this.knownUpstreamKeys]);
    this.lastError = `[${code}] ${message}`;
    throw Object.assign(new Error(message), { code });
  }
  handlers() {
    const control = (fn) => (args) => this.enqueue(() => fn(args)).catch((error) => this.report(error));
    return {
      "ui.status": () => this.status().catch((error) => this.report(error)),
      "ui.save": control((args) => this.save(args)),
      "ui.saveAndStart": control((args) => this.save(args, true)),
      "ui.remove": control((args) => this.remove(args)),
      "ui.start": control(async (args) => {
        await this.load();
        this.checkRevision(args.revision);
        return this.start(typeof args.id === "string" ? args.id : void 0);
      }),
      "ui.stop": control(async (args) => {
        await this.load();
        this.checkRevision(args.revision);
        await this.stop(typeof args.id === "string" ? args.id : void 0);
        return this.status();
      }),
      "ui.models": (args) => this.checkService(args ?? {}, false).catch((error) => this.report(error)),
      "ui.test": (args) => this.checkService(args ?? {}, true).catch((error) => this.report(error)),
      "ui.bind": control(async () => {
        await this.load();
        await this.hostRequest("host.clipboard.write", { text: await this.key() });
        return { ok: true };
      }),
      "ui.copyUrl": control(async (args) => {
        await this.load();
        this.checkRevision(args.revision);
        const entry = this.resolveEntry(args.id);
        const url = `http://127.0.0.1:${entry.port}/v1`;
        await this.hostRequest("host.clipboard.write", { text: url });
        return { ok: true, url };
      }),
      "ui.copyModel": control(async (args) => {
        await this.load();
        const entry = this.resolveEntry(args.id);
        if (typeof args.model !== "string" || !this.models.get(entry.id)?.some((model) => model.id === args.model)) throw new Error("\u8BF7\u5237\u65B0\u5F53\u524D\u670D\u52A1\u7684\u6A21\u578B\u76EE\u5F55\u518D\u590D\u5236\u3002");
        await this.hostRequest("host.clipboard.write", { text: args.model });
        return { ok: true };
      }),
      "hooks.boot": control(async () => {
        await this.load();
        if (!this.config.autoStart) return { started: false };
        if (!this.saved) return { started: false };
        await this.start();
        return { started: true };
      }),
      "hooks.stop": control(async () => {
        await this.stop();
        return { stopped: true };
      }),
      "hooks.session": (args) => this.session(args)
    };
  }
  async shutdown() {
    this.closing = true;
    await this.stop();
    await this.serial;
    await this.stop();
    this.localKey = "";
    this.knownUpstreamKeys.clear();
    this.models.clear();
    this.verified.clear();
  }
};

// src/index.ts
delete process.env.AICODE_IPC_SOCKET;
delete process.env.AICODE_IPC_TOKEN;
if (Number(process.versions.node.split(".")[0]) < 22) throw new Error("MMSP Bridge requires Node.js 22 or later");
var runtime = new PluginRuntime(import_plugin_sdk.hostCall);
(0, import_plugin_sdk.definePlugin)({ handlers: runtime.handlers() });
var exiting = false;
var shutdown = (code = 0) => {
  if (exiting) return;
  exiting = true;
  const deadline = setTimeout(() => process.exit(1), 3e3);
  deadline.unref();
  void runtime.shutdown().then(() => process.exit(code), () => process.exit(1));
};
function fatal(origin) {
  if (exiting) return;
  process.stderr.write(`[local.mmsp-bridge] ${origin}; stopping runtime
`);
  shutdown(1);
}
process.once("uncaughtException", (_error, origin) => fatal(origin));
process.once("unhandledRejection", () => fatal("unhandledRejection"));
process.stdout.once("error", () => fatal("stdout disconnected"));
process.stdin.once("error", () => fatal("stdin disconnected"));
process.once("SIGTERM", () => shutdown());
process.once("SIGINT", () => shutdown());
process.stdin.once("end", () => shutdown());
