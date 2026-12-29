var __getOwnPropNames = Object.getOwnPropertyNames;
var __commonJS = (cb, mod) => function __require() {
  try {
    return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
  } catch (e) {
    throw mod = 0, e;
  }
};

// ../batalha-naval-3d/node_modules/ws/lib/constants.js
var require_constants = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/constants.js"(exports2, module2) {
    "use strict";
    var BINARY_TYPES = ["nodebuffer", "arraybuffer", "fragments"];
    var hasBlob = typeof Blob !== "undefined";
    if (hasBlob) BINARY_TYPES.push("blob");
    module2.exports = {
      BINARY_TYPES,
      CLOSE_TIMEOUT: 3e4,
      EMPTY_BUFFER: Buffer.alloc(0),
      GUID: "258EAFA5-E914-47DA-95CA-C5AB0DC85B11",
      hasBlob,
      kForOnEventAttribute: /* @__PURE__ */ Symbol("kIsForOnEventAttribute"),
      kListener: /* @__PURE__ */ Symbol("kListener"),
      kStatusCode: /* @__PURE__ */ Symbol("status-code"),
      kWebSocket: /* @__PURE__ */ Symbol("websocket"),
      NOOP: () => {
      }
    };
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/buffer-util.js
var require_buffer_util = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/buffer-util.js"(exports2, module2) {
    "use strict";
    var { websocketMask, websocketUnmask } = require("http");
    var {
      types: { isAnyArrayBuffer }
    } = require("util");
    var { EMPTY_BUFFER } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    function concat(list, totalLength) {
      if (list.length === 0) return EMPTY_BUFFER;
      if (list.length === 1) return list[0];
      const target = Buffer.allocUnsafe(totalLength);
      let offset = 0;
      for (let i = 0; i < list.length; i++) {
        const buf = list[i];
        target.set(buf, offset);
        offset += buf.length;
      }
      if (offset < totalLength) {
        return new FastBuffer(target.buffer, target.byteOffset, offset);
      }
      return target;
    }
    function concatSlow(list, totalLength) {
      if (list.length === 0) return EMPTY_BUFFER;
      if (list.length === 1) {
        const buf = list[0];
        if (buf.length === buf.buffer.byteLength) return buf;
        const target2 = Buffer.allocUnsafeSlow(buf.length);
        target2.set(buf);
        return target2;
      }
      const target = Buffer.allocUnsafeSlow(totalLength);
      let offset = 0;
      for (let i = 0; i < list.length; i++) {
        const buf = list[i];
        target.set(buf, offset);
        offset += buf.length;
      }
      if (offset < totalLength) {
        return new FastBuffer(target.buffer, target.byteOffset, offset);
      }
      return target;
    }
    function _mask(source, mask, output, offset, length) {
      for (let i = 0; i < length; i++) {
        output[offset + i] = source[i] ^ mask[i & 3];
      }
    }
    function _unmask(buffer, mask) {
      for (let i = 0; i < buffer.length; i++) {
        buffer[i] ^= mask[i & 3];
      }
    }
    function toArrayBuffer(buf) {
      if (buf.length === buf.buffer.byteLength) {
        return buf.buffer;
      }
      return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.length);
    }
    function toBuffer(data) {
      toBuffer.readOnly = true;
      if (Buffer.isBuffer(data)) return data;
      let buf;
      if (isAnyArrayBuffer(data)) {
        buf = new FastBuffer(data);
      } else if (ArrayBuffer.isView(data)) {
        buf = new FastBuffer(data.buffer, data.byteOffset, data.byteLength);
      } else {
        buf = Buffer.from(data);
        toBuffer.readOnly = false;
      }
      return buf;
    }
    module2.exports = {
      concat,
      concatSlow,
      mask: _mask,
      toArrayBuffer,
      toBuffer,
      unmask: _unmask
    };
    if (websocketMask) {
      module2.exports.mask = function(source, mask, output, offset, length) {
        if (length < 24) _mask(source, mask, output, offset, length);
        else websocketMask(source, mask, output, offset, length);
      };
      module2.exports.unmask = function(buffer, mask) {
        if (buffer.length < 24) _unmask(buffer, mask);
        else websocketUnmask(buffer, mask);
      };
    } else if (!process.env.WS_NO_BUFFER_UTIL) {
      try {
        const bufferUtil = require("bufferutil");
        module2.exports.mask = function(source, mask, output, offset, length) {
          if (length < 48) _mask(source, mask, output, offset, length);
          else bufferUtil.mask(source, mask, output, offset, length);
        };
        module2.exports.unmask = function(buffer, mask) {
          if (buffer.length < 32) _unmask(buffer, mask);
          else bufferUtil.unmask(buffer, mask);
        };
      } catch (e) {
      }
    }
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/limiter.js
var require_limiter = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/limiter.js"(exports2, module2) {
    "use strict";
    var kDone = /* @__PURE__ */ Symbol("kDone");
    var kRun = /* @__PURE__ */ Symbol("kRun");
    var Limiter = class {
      /**
       * Creates a new `Limiter`.
       *
       * @param {Number} [concurrency=Infinity] The maximum number of jobs allowed
       *     to run concurrently
       */
      constructor(concurrency) {
        this[kDone] = () => {
          this.pending--;
          this[kRun]();
        };
        this.concurrency = concurrency || Infinity;
        this.jobs = [];
        this.pending = 0;
      }
      /**
       * Adds a job to the queue.
       *
       * @param {Function} job The job to run
       * @public
       */
      add(job) {
        this.jobs.push(job);
        this[kRun]();
      }
      /**
       * Removes a job from the queue and runs it if possible.
       *
       * @private
       */
      [kRun]() {
        if (this.pending === this.concurrency) return;
        if (this.jobs.length) {
          const job = this.jobs.shift();
          this.pending++;
          job(this[kDone]);
        }
      }
    };
    module2.exports = Limiter;
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/permessage-deflate.js
var require_permessage_deflate = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/permessage-deflate.js"(exports2, module2) {
    "use strict";
    var zlib2 = require("zlib");
    var bufferUtil = require_buffer_util();
    var Limiter = require_limiter();
    var { kStatusCode, NOOP } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    var TRAILER = Buffer.from([0, 0, 255, 255]);
    var kPerMessageDeflate = /* @__PURE__ */ Symbol("permessage-deflate");
    var kTotalLength = /* @__PURE__ */ Symbol("total-length");
    var kCallback = /* @__PURE__ */ Symbol("callback");
    var kBuffers = /* @__PURE__ */ Symbol("buffers");
    var windowBitsRegex = /^(?:[89]|1[0-5])$/;
    var zlibLimiter;
    var PerMessageDeflate = class {
      /**
       * Creates a PerMessageDeflate instance.
       *
       * @param {Object} [options] Configuration options
       * @param {(Boolean|Number)} [options.clientMaxWindowBits] Advertise support
       *     for, or request, a custom client window size
       * @param {Boolean} [options.clientNoContextTakeover=false] Advertise/
       *     acknowledge disabling of client context takeover
       * @param {Number} [options.concurrencyLimit=10] The number of concurrent
       *     calls to zlib
       * @param {Boolean} [options.isServer=false] Create the instance in either
       *     server or client mode
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {(Boolean|Number)} [options.serverMaxWindowBits] Request/confirm the
       *     use of a custom server window size
       * @param {Boolean} [options.serverNoContextTakeover=false] Request/accept
       *     disabling of server context takeover
       * @param {Number} [options.threshold=1024] Size (in bytes) below which
       *     messages should not be compressed if context takeover is disabled
       * @param {Object} [options.zlibDeflateOptions] Options to pass to zlib on
       *     deflate
       * @param {Object} [options.zlibInflateOptions] Options to pass to zlib on
       *     inflate
       */
      constructor(options) {
        this._options = options || {};
        this._threshold = this._options.threshold !== void 0 ? this._options.threshold : 1024;
        this._maxPayload = this._options.maxPayload | 0;
        this._isServer = !!this._options.isServer;
        this._deflate = null;
        this._inflate = null;
        this.params = null;
        if (!zlibLimiter) {
          const concurrency = this._options.concurrencyLimit !== void 0 ? this._options.concurrencyLimit : 10;
          zlibLimiter = new Limiter(concurrency);
        }
      }
      /**
       * @type {String}
       */
      static get extensionName() {
        return "permessage-deflate";
      }
      /**
       * Create an extension negotiation offer.
       *
       * @return {Object} Extension parameters
       * @public
       */
      offer() {
        const params = {};
        if (this._options.serverNoContextTakeover) {
          params.server_no_context_takeover = true;
        }
        if (this._options.clientNoContextTakeover) {
          params.client_no_context_takeover = true;
        }
        if (this._options.serverMaxWindowBits) {
          params.server_max_window_bits = this._options.serverMaxWindowBits;
        }
        if (this._options.clientMaxWindowBits) {
          params.client_max_window_bits = this._options.clientMaxWindowBits;
        } else if (this._options.clientMaxWindowBits == null) {
          params.client_max_window_bits = true;
        }
        return params;
      }
      /**
       * Accept an extension negotiation offer/response.
       *
       * @param {Array} configurations The extension negotiation offers/response
       * @return {Object} Accepted configuration
       * @public
       */
      accept(configurations) {
        configurations = this.normalizeParams(configurations);
        this.params = this._isServer ? this.acceptAsServer(configurations) : this.acceptAsClient(configurations);
        return this.params;
      }
      /**
       * Releases all resources used by the extension.
       *
       * @public
       */
      cleanup() {
        if (this._inflate) {
          this._inflate.close();
          this._inflate = null;
        }
        if (this._deflate) {
          const callback = this._deflate[kCallback];
          this._deflate.close();
          this._deflate = null;
          if (callback) {
            callback(
              new Error(
                "The deflate stream was closed while data was being processed"
              )
            );
          }
        }
      }
      /**
       *  Accept an extension negotiation offer.
       *
       * @param {Array} offers The extension negotiation offers
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsServer(offers) {
        const opts = this._options;
        const accepted = offers.find((params) => {
          if (opts.serverNoContextTakeover === false && params.server_no_context_takeover || params.server_max_window_bits && (opts.serverMaxWindowBits === false || typeof opts.serverMaxWindowBits === "number" && opts.serverMaxWindowBits > params.server_max_window_bits) || typeof opts.clientMaxWindowBits === "number" && (typeof params.client_max_window_bits === "number" ? opts.clientMaxWindowBits > params.client_max_window_bits : !params.client_max_window_bits)) {
            return false;
          }
          return true;
        });
        if (!accepted) {
          throw new Error("None of the extension offers can be accepted");
        }
        if (opts.serverNoContextTakeover) {
          accepted.server_no_context_takeover = true;
        }
        if (opts.clientNoContextTakeover) {
          accepted.client_no_context_takeover = true;
        }
        if (typeof opts.serverMaxWindowBits === "number") {
          accepted.server_max_window_bits = opts.serverMaxWindowBits;
        }
        if (typeof opts.clientMaxWindowBits === "number") {
          accepted.client_max_window_bits = opts.clientMaxWindowBits;
        } else if (accepted.client_max_window_bits === true || opts.clientMaxWindowBits === false) {
          delete accepted.client_max_window_bits;
        }
        return accepted;
      }
      /**
       * Accept the extension negotiation response.
       *
       * @param {Array} response The extension negotiation response
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsClient(response) {
        if (response.length > 1) {
          throw new Error("Multiple extension negotiation responses");
        }
        const params = response[0];
        if (!params.client_no_context_takeover) {
          if (this._options.clientNoContextTakeover) {
            params.client_no_context_takeover = true;
          }
        } else if (this._options.clientNoContextTakeover === false) {
          throw new Error('Unexpected parameter "client_no_context_takeover"');
        }
        if (this._options.serverNoContextTakeover && !params.server_no_context_takeover) {
          throw new Error('Missing parameter "server_no_context_takeover"');
        }
        if (!params.client_max_window_bits) {
          if (typeof this._options.clientMaxWindowBits === "number") {
            params.client_max_window_bits = this._options.clientMaxWindowBits;
          }
        } else if (this._options.clientMaxWindowBits === false || typeof this._options.clientMaxWindowBits === "number" && params.client_max_window_bits > this._options.clientMaxWindowBits) {
          throw new Error(
            'Unexpected or invalid parameter "client_max_window_bits"'
          );
        }
        if (typeof this._options.serverMaxWindowBits === "number" && (!params.server_max_window_bits || params.server_max_window_bits > this._options.serverMaxWindowBits)) {
          throw new Error('Missing or invalid parameter "server_max_window_bits"');
        }
        return params;
      }
      /**
       * Normalize parameters.
       *
       * @param {Array} configurations The extension negotiation offers/response
       * @return {Array} The offers/response with normalized parameters
       * @private
       */
      normalizeParams(configurations) {
        configurations.forEach((params) => {
          Object.keys(params).forEach((key) => {
            let value = params[key];
            if (value.length > 1) {
              throw new Error(`Parameter "${key}" must have only a single value`);
            }
            value = value[0];
            if (key === "client_max_window_bits") {
              if (value !== true) {
                if (!windowBitsRegex.test(value)) {
                  throw new TypeError(
                    `Invalid value for parameter "${key}": ${value}`
                  );
                }
                value = +value;
              } else if (!this._isServer) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
            } else if (key === "server_max_window_bits") {
              if (!windowBitsRegex.test(value)) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
              value = +value;
            } else if (key === "client_no_context_takeover" || key === "server_no_context_takeover") {
              if (value !== true) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
            } else {
              throw new Error(`Unknown parameter "${key}"`);
            }
            params[key] = value;
          });
        });
        return configurations;
      }
      /**
       * Decompress data. Concurrency limited.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      decompress(data, fin, callback) {
        zlibLimiter.add((done) => {
          this._decompress(data, fin, (err, result) => {
            done();
            callback(err, result);
          });
        });
      }
      /**
       * Compress data. Concurrency limited.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      compress(data, fin, callback) {
        zlibLimiter.add((done) => {
          this._compress(data, fin, (err, result) => {
            done();
            callback(err, result);
          });
        });
      }
      /**
       * Decompress data.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _decompress(data, fin, callback) {
        const endpoint = this._isServer ? "client" : "server";
        if (!this._inflate) {
          const key = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key] !== "number" ? zlib2.Z_DEFAULT_WINDOWBITS : this.params[key];
          this._inflate = zlib2.createInflateRaw({
            ...this._options.zlibInflateOptions,
            windowBits
          });
          this._inflate[kPerMessageDeflate] = this;
          this._inflate[kTotalLength] = 0;
          this._inflate[kBuffers] = [];
          this._inflate.on("error", inflateOnError);
          this._inflate.on("data", inflateOnData);
        }
        this._inflate[kCallback] = callback;
        this._inflate.write(data);
        if (fin) this._inflate.write(TRAILER);
        this._inflate.flush(() => {
          if (!this._inflate) {
            return;
          }
          const concat = fin ? bufferUtil.concat : bufferUtil.concatSlow;
          const data2 = concat(this._inflate[kBuffers], this._inflate[kTotalLength]);
          if (this._inflate._readableState.endEmitted) {
            this._inflate.close();
            this._inflate = null;
          } else {
            this._inflate[kTotalLength] = 0;
            this._inflate[kBuffers] = [];
            if (fin && this.params[`${endpoint}_no_context_takeover`]) {
              this._inflate.reset();
            }
          }
          callback(null, data2);
        });
      }
      /**
       * Compress data.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _compress(data, fin, callback) {
        const endpoint = this._isServer ? "server" : "client";
        if (!this._deflate) {
          const key = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key] !== "number" ? zlib2.Z_DEFAULT_WINDOWBITS : this.params[key];
          this._deflate = zlib2.createDeflateRaw({
            ...this._options.zlibDeflateOptions,
            windowBits
          });
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          this._deflate.on("data", deflateOnData);
        }
        this._deflate[kCallback] = callback;
        this._deflate.write(data);
        this._deflate.flush(zlib2.Z_SYNC_FLUSH, () => {
          if (!this._deflate) {
            return;
          }
          let data2 = bufferUtil.concat(
            this._deflate[kBuffers],
            this._deflate[kTotalLength]
          );
          if (fin) {
            data2 = new FastBuffer(data2.buffer, data2.byteOffset, data2.length - 4);
          }
          this._deflate[kCallback] = null;
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          if (fin && this.params[`${endpoint}_no_context_takeover`]) {
            this._deflate.reset();
          }
          callback(null, data2);
        });
      }
    };
    module2.exports = PerMessageDeflate;
    function deflateOnData(chunk) {
      this[kBuffers].push(chunk);
      this[kTotalLength] += chunk.length;
    }
    function inflateOnData(chunk) {
      this[kTotalLength] += chunk.length;
      if (this[kPerMessageDeflate]._maxPayload < 1 || this[kTotalLength] <= this[kPerMessageDeflate]._maxPayload) {
        this[kBuffers].push(chunk);
        return;
      }
      this.removeListener("data", inflateOnData);
      this.removeListener("error", inflateOnError);
      this.on("error", NOOP);
      this.close();
      this[kPerMessageDeflate]._inflate = null;
      const err = new RangeError("Max payload size exceeded");
      err.code = "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH";
      err[kStatusCode] = 1009;
      this[kCallback](err);
    }
    function inflateOnError(err) {
      this[kPerMessageDeflate]._inflate = null;
      err[kStatusCode] = 1007;
      this[kCallback](err);
    }
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/validation.js
var require_validation = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/validation.js"(exports2, module2) {
    "use strict";
    var { isUtf8 } = require("buffer");
    var { hasBlob } = require_constants();
    var tokenChars = [
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 0 - 15
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 16 - 31
      0,
      1,
      0,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      1,
      1,
      0,
      1,
      1,
      0,
      // 32 - 47
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      0,
      0,
      0,
      // 48 - 63
      0,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 64 - 79
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      1,
      1,
      // 80 - 95
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 96 - 111
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      1,
      0,
      1,
      0
      // 112 - 127
    ];
    function isValidStatusCode(code) {
      return code >= 1e3 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006 || code >= 3e3 && code <= 4999;
    }
    function _isValidUTF8(buf) {
      const len = buf.length;
      let i = 0;
      while (i < len) {
        if ((buf[i] & 128) === 0) {
          i++;
        } else if ((buf[i] & 224) === 192) {
          if (i + 1 === len || (buf[i + 1] & 192) !== 128 || (buf[i] & 254) === 192) {
            return false;
          }
          i += 2;
        } else if ((buf[i] & 240) === 224) {
          if (i + 2 >= len || (buf[i + 1] & 192) !== 128 || (buf[i + 2] & 192) !== 128 || buf[i] === 224 && (buf[i + 1] & 224) === 128 || // Overlong
          buf[i] === 237 && (buf[i + 1] & 224) === 160) {
            return false;
          }
          i += 3;
        } else if ((buf[i] & 248) === 240) {
          if (i + 3 >= len || (buf[i + 1] & 192) !== 128 || (buf[i + 2] & 192) !== 128 || (buf[i + 3] & 192) !== 128 || buf[i] === 240 && (buf[i + 1] & 240) === 128 || // Overlong
          buf[i] === 244 && buf[i + 1] > 143 || buf[i] > 244) {
            return false;
          }
          i += 4;
        } else {
          return false;
        }
      }
      return true;
    }
    function isBlob(value) {
      return hasBlob && typeof value === "object" && typeof value.arrayBuffer === "function" && typeof value.type === "string" && typeof value.stream === "function" && (value[Symbol.toStringTag] === "Blob" || value[Symbol.toStringTag] === "File");
    }
    module2.exports = {
      isBlob,
      isValidStatusCode,
      isValidUTF8: _isValidUTF8,
      tokenChars
    };
    if (isUtf8) {
      module2.exports.isValidUTF8 = function(buf) {
        return buf.length < 24 ? _isValidUTF8(buf) : isUtf8(buf);
      };
    } else if (!process.env.WS_NO_UTF_8_VALIDATE) {
      try {
        const isValidUTF8 = require("utf-8-validate");
        module2.exports.isValidUTF8 = function(buf) {
          return buf.length < 32 ? _isValidUTF8(buf) : isValidUTF8(buf);
        };
      } catch (e) {
      }
    }
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/receiver.js
var require_receiver = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/receiver.js"(exports2, module2) {
    "use strict";
    var { Writable } = require("stream");
    var PerMessageDeflate = require_permessage_deflate();
    var {
      BINARY_TYPES,
      EMPTY_BUFFER,
      kStatusCode,
      kWebSocket
    } = require_constants();
    var { concat, toArrayBuffer, unmask } = require_buffer_util();
    var { isValidStatusCode, isValidUTF8 } = require_validation();
    var FastBuffer = Buffer[Symbol.species];
    var GET_INFO = 0;
    var GET_PAYLOAD_LENGTH_16 = 1;
    var GET_PAYLOAD_LENGTH_64 = 2;
    var GET_MASK = 3;
    var GET_DATA = 4;
    var INFLATING = 5;
    var DEFER_EVENT = 6;
    var Receiver = class extends Writable {
      /**
       * Creates a Receiver instance.
       *
       * @param {Object} [options] Options object
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {String} [options.binaryType=nodebuffer] The type for binary data
       * @param {Object} [options.extensions] An object containing the negotiated
       *     extensions
       * @param {Boolean} [options.isServer=false] Specifies whether to operate in
       *     client or server mode
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       */
      constructor(options = {}) {
        super();
        this._allowSynchronousEvents = options.allowSynchronousEvents !== void 0 ? options.allowSynchronousEvents : true;
        this._binaryType = options.binaryType || BINARY_TYPES[0];
        this._extensions = options.extensions || {};
        this._isServer = !!options.isServer;
        this._maxBufferedChunks = options.maxBufferedChunks | 0;
        this._maxFragments = options.maxFragments | 0;
        this._maxPayload = options.maxPayload | 0;
        this._skipUTF8Validation = !!options.skipUTF8Validation;
        this[kWebSocket] = void 0;
        this._bufferedBytes = 0;
        this._buffers = [];
        this._headIndex = 0;
        this._compressed = false;
        this._payloadLength = 0;
        this._mask = void 0;
        this._fragmented = 0;
        this._masked = false;
        this._fin = false;
        this._opcode = 0;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._numFragments = 0;
        this._fragments = [];
        this._errored = false;
        this._loop = false;
        this._state = GET_INFO;
      }
      /**
       * Implements `Writable.prototype._write()`.
       *
       * @param {Buffer} chunk The chunk of data to write
       * @param {String} encoding The character encoding of `chunk`
       * @param {Function} cb Callback
       * @private
       */
      _write(chunk, encoding, cb) {
        if (this._errored || this._opcode === 8 && this._state === GET_INFO) {
          cb();
          return;
        }
        if (this._maxBufferedChunks > 0 && this._buffers.length >= this._maxBufferedChunks) {
          cb(
            this.createError(
              RangeError,
              "Too many buffered chunks",
              false,
              1008,
              "WS_ERR_TOO_MANY_BUFFERED_PARTS"
            )
          );
          return;
        }
        this._bufferedBytes += chunk.length;
        this._buffers.push(chunk);
        this.startLoop(cb);
      }
      /**
       * Consumes `n` bytes from the buffered data.
       *
       * @param {Number} n The number of bytes to consume
       * @return {Buffer} The consumed bytes
       * @private
       */
      consume(n) {
        this._bufferedBytes -= n;
        const head = this._buffers[this._headIndex];
        if (n === head.length) {
          this._headIndex++;
          if (!this._fin && !this._compressed && this._state === GET_DATA && head.length !== head.buffer.byteLength) {
            const dst2 = Buffer.allocUnsafeSlow(n);
            dst2.set(head);
            return dst2;
          }
          return head;
        }
        if (n < head.length) {
          this._buffers[this._headIndex] = new FastBuffer(
            head.buffer,
            head.byteOffset + n,
            head.length - n
          );
          if (!this._fin && !this._compressed && this._state === GET_DATA) {
            const dst2 = Buffer.allocUnsafeSlow(n);
            dst2.set(new Uint8Array(head.buffer, head.byteOffset, n));
            return dst2;
          }
          return new FastBuffer(head.buffer, head.byteOffset, n);
        }
        let dst;
        if (!this._fin && !this._compressed && this._state === GET_DATA) {
          dst = Buffer.allocUnsafeSlow(n);
        } else {
          dst = Buffer.allocUnsafe(n);
        }
        do {
          const buf = this._buffers[this._headIndex];
          const offset = dst.length - n;
          if (n >= buf.length) {
            dst.set(buf, offset);
            this._headIndex++;
          } else {
            dst.set(new Uint8Array(buf.buffer, buf.byteOffset, n), offset);
            this._buffers[this._headIndex] = new FastBuffer(
              buf.buffer,
              buf.byteOffset + n,
              buf.length - n
            );
          }
          n -= buf.length;
        } while (n > 0);
        return dst;
      }
      /**
       * Flushes already consumed buffers.
       *
       * @private
       */
      flushConsumedBuffers() {
        if (this._headIndex === 0) return;
        this._buffers.splice(0, this._headIndex);
        this._headIndex = 0;
      }
      /**
       * Starts the parsing loop.
       *
       * @param {Function} cb Callback
       * @private
       */
      startLoop(cb) {
        this._loop = true;
        do {
          switch (this._state) {
            case GET_INFO:
              this.getInfo(cb);
              break;
            case GET_PAYLOAD_LENGTH_16:
              this.getPayloadLength16(cb);
              break;
            case GET_PAYLOAD_LENGTH_64:
              this.getPayloadLength64(cb);
              break;
            case GET_MASK:
              this.getMask();
              break;
            case GET_DATA:
              this.getData(cb);
              break;
            case INFLATING:
            case DEFER_EVENT:
              this.flushConsumedBuffers();
              this._loop = false;
              return;
          }
        } while (this._loop);
        this.flushConsumedBuffers();
        if (!this._errored) cb();
      }
      /**
       * Reads the first two bytes of a frame.
       *
       * @param {Function} cb Callback
       * @private
       */
      getInfo(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        let buf = this._buffers[this._headIndex];
        if (buf.length > 2) {
          this._bufferedBytes -= 2;
          this._buffers[this._headIndex] = new FastBuffer(
            buf.buffer,
            buf.byteOffset + 2,
            buf.length - 2
          );
        } else {
          buf = this.consume(2);
        }
        if ((buf[0] & 48) !== 0) {
          const error = this.createError(
            RangeError,
            "RSV2 and RSV3 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_2_3"
          );
          cb(error);
          return;
        }
        const compressed = (buf[0] & 64) === 64;
        if (compressed && !this._extensions[PerMessageDeflate.extensionName]) {
          const error = this.createError(
            RangeError,
            "RSV1 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_1"
          );
          cb(error);
          return;
        }
        this._fin = (buf[0] & 128) === 128;
        this._opcode = buf[0] & 15;
        this._payloadLength = buf[1] & 127;
        if (this._opcode === 0) {
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (!this._fragmented) {
            const error = this.createError(
              RangeError,
              "invalid opcode 0",
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._opcode = this._fragmented;
        } else if (this._opcode === 1 || this._opcode === 2) {
          if (this._fragmented) {
            const error = this.createError(
              RangeError,
              `invalid opcode ${this._opcode}`,
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._compressed = compressed;
        } else if (this._opcode > 7 && this._opcode < 11) {
          if (!this._fin) {
            const error = this.createError(
              RangeError,
              "FIN must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_FIN"
            );
            cb(error);
            return;
          }
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (this._payloadLength > 125 || this._opcode === 8 && this._payloadLength === 1) {
            const error = this.createError(
              RangeError,
              `invalid payload length ${this._payloadLength}`,
              true,
              1002,
              "WS_ERR_INVALID_CONTROL_PAYLOAD_LENGTH"
            );
            cb(error);
            return;
          }
        } else {
          const error = this.createError(
            RangeError,
            `invalid opcode ${this._opcode}`,
            true,
            1002,
            "WS_ERR_INVALID_OPCODE"
          );
          cb(error);
          return;
        }
        if (!this._fin && !this._fragmented) this._fragmented = this._opcode;
        this._masked = (buf[1] & 128) === 128;
        if (this._isServer) {
          if (!this._masked) {
            const error = this.createError(
              RangeError,
              "MASK must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_MASK"
            );
            cb(error);
            return;
          }
        } else if (this._masked) {
          const error = this.createError(
            RangeError,
            "MASK must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_MASK"
          );
          cb(error);
          return;
        }
        if (this._payloadLength === 126) this._state = GET_PAYLOAD_LENGTH_16;
        else if (this._payloadLength === 127) this._state = GET_PAYLOAD_LENGTH_64;
        else this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+16).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength16(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        this._payloadLength = this.consume(2).readUInt16BE(0);
        this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+64).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength64(cb) {
        if (this._bufferedBytes < 8) {
          this._loop = false;
          return;
        }
        const buf = this.consume(8);
        const num = buf.readUInt32BE(0);
        if (num > Math.pow(2, 53 - 32) - 1) {
          const error = this.createError(
            RangeError,
            "Unsupported WebSocket frame: payload length > 2^53 - 1",
            false,
            1009,
            "WS_ERR_UNSUPPORTED_DATA_PAYLOAD_LENGTH"
          );
          cb(error);
          return;
        }
        this._payloadLength = num * Math.pow(2, 32) + buf.readUInt32BE(4);
        this.haveLength(cb);
      }
      /**
       * Payload length has been read.
       *
       * @param {Function} cb Callback
       * @private
       */
      haveLength(cb) {
        if (this._payloadLength && this._opcode < 8) {
          this._totalPayloadLength += this._payloadLength;
          if (this._totalPayloadLength > this._maxPayload && this._maxPayload > 0) {
            const error = this.createError(
              RangeError,
              "Max payload size exceeded",
              false,
              1009,
              "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
            );
            cb(error);
            return;
          }
        }
        if (this._masked) this._state = GET_MASK;
        else this._state = GET_DATA;
      }
      /**
       * Reads mask bytes.
       *
       * @private
       */
      getMask() {
        if (this._bufferedBytes < 4) {
          this._loop = false;
          return;
        }
        this._mask = this.consume(4);
        this._state = GET_DATA;
      }
      /**
       * Reads data bytes.
       *
       * @param {Function} cb Callback
       * @private
       */
      getData(cb) {
        let data = EMPTY_BUFFER;
        if (this._payloadLength) {
          if (this._bufferedBytes < this._payloadLength) {
            this._loop = false;
            return;
          }
          data = this.consume(this._payloadLength);
          if (this._masked && (this._mask[0] | this._mask[1] | this._mask[2] | this._mask[3]) !== 0) {
            unmask(data, this._mask);
          }
        }
        this._mask = void 0;
        if (this._opcode > 7) {
          this.controlMessage(data, cb);
          return;
        }
        if (this._maxFragments > 0 && ++this._numFragments > this._maxFragments) {
          const error = this.createError(
            RangeError,
            "Too many message fragments",
            false,
            1008,
            "WS_ERR_TOO_MANY_BUFFERED_PARTS"
          );
          cb(error);
          return;
        }
        if (this._compressed) {
          this._state = INFLATING;
          this.decompress(data, cb);
          return;
        }
        if (data.length) {
          this._messageLength = this._totalPayloadLength;
          this._fragments.push(data);
        }
        this.dataMessage(cb);
      }
      /**
       * Decompresses data.
       *
       * @param {Buffer} data Compressed data
       * @param {Function} cb Callback
       * @private
       */
      decompress(data, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate.extensionName];
        perMessageDeflate.decompress(data, this._fin, (err, buf) => {
          if (err) return cb(err);
          if (buf.length) {
            this._messageLength += buf.length;
            if (this._messageLength > this._maxPayload && this._maxPayload > 0) {
              const error = this.createError(
                RangeError,
                "Max payload size exceeded",
                false,
                1009,
                "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
              );
              cb(error);
              return;
            }
            this._fragments.push(buf);
          }
          this.dataMessage(cb);
          if (this._state === GET_INFO) this.startLoop(cb);
        });
      }
      /**
       * Handles a data message.
       *
       * @param {Function} cb Callback
       * @private
       */
      dataMessage(cb) {
        if (!this._fin) {
          this._state = GET_INFO;
          return;
        }
        const messageLength = this._messageLength;
        const fragments = this._fragments;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._fragmented = 0;
        this._numFragments = 0;
        this._fragments = [];
        if (this._opcode === 2) {
          let data;
          if (this._binaryType === "nodebuffer") {
            data = concat(fragments, messageLength);
          } else if (this._binaryType === "arraybuffer") {
            data = toArrayBuffer(concat(fragments, messageLength));
          } else if (this._binaryType === "blob") {
            data = new Blob(fragments);
          } else {
            data = fragments;
          }
          if (this._allowSynchronousEvents) {
            this.emit("message", data, true);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", data, true);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        } else {
          const buf = concat(fragments, messageLength);
          if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
            const error = this.createError(
              Error,
              "invalid UTF-8 sequence",
              true,
              1007,
              "WS_ERR_INVALID_UTF8"
            );
            cb(error);
            return;
          }
          if (this._state === INFLATING || this._allowSynchronousEvents) {
            this.emit("message", buf, false);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", buf, false);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        }
      }
      /**
       * Handles a control message.
       *
       * @param {Buffer} data Data to handle
       * @return {(Error|RangeError|undefined)} A possible error
       * @private
       */
      controlMessage(data, cb) {
        if (this._opcode === 8) {
          if (data.length === 0) {
            this._loop = false;
            this.emit("conclude", 1005, EMPTY_BUFFER);
            this.end();
          } else {
            const code = data.readUInt16BE(0);
            if (!isValidStatusCode(code)) {
              const error = this.createError(
                RangeError,
                `invalid status code ${code}`,
                true,
                1002,
                "WS_ERR_INVALID_CLOSE_CODE"
              );
              cb(error);
              return;
            }
            const buf = new FastBuffer(
              data.buffer,
              data.byteOffset + 2,
              data.length - 2
            );
            if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
              const error = this.createError(
                Error,
                "invalid UTF-8 sequence",
                true,
                1007,
                "WS_ERR_INVALID_UTF8"
              );
              cb(error);
              return;
            }
            this._loop = false;
            this.emit("conclude", code, buf);
            this.end();
          }
          this._state = GET_INFO;
          return;
        }
        if (this._allowSynchronousEvents) {
          this.emit(this._opcode === 9 ? "ping" : "pong", data);
          this._state = GET_INFO;
        } else {
          this._state = DEFER_EVENT;
          setImmediate(() => {
            this.emit(this._opcode === 9 ? "ping" : "pong", data);
            this._state = GET_INFO;
            this.startLoop(cb);
          });
        }
      }
      /**
       * Builds an error object.
       *
       * @param {function(new:Error|RangeError)} ErrorCtor The error constructor
       * @param {String} message The error message
       * @param {Boolean} prefix Specifies whether or not to add a default prefix to
       *     `message`
       * @param {Number} statusCode The status code
       * @param {String} errorCode The exposed error code
       * @return {(Error|RangeError)} The error
       * @private
       */
      createError(ErrorCtor, message, prefix, statusCode, errorCode) {
        this._loop = false;
        this._errored = true;
        const err = new ErrorCtor(
          prefix ? `Invalid WebSocket frame: ${message}` : message
        );
        Error.captureStackTrace(err, this.createError);
        err.code = errorCode;
        err[kStatusCode] = statusCode;
        return err;
      }
    };
    module2.exports = Receiver;
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/sender.js
var require_sender = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/sender.js"(exports2, module2) {
    "use strict";
    var { Duplex } = require("stream");
    var { randomFillSync } = require("crypto");
    var {
      types: { isUint8Array }
    } = require("util");
    var PerMessageDeflate = require_permessage_deflate();
    var { EMPTY_BUFFER, kWebSocket, NOOP } = require_constants();
    var { isBlob, isValidStatusCode } = require_validation();
    var { mask: applyMask, toBuffer } = require_buffer_util();
    var kByteLength = /* @__PURE__ */ Symbol("kByteLength");
    var maskBuffer = Buffer.alloc(4);
    var RANDOM_POOL_SIZE = 8 * 1024;
    var randomPool;
    var randomPoolPointer = RANDOM_POOL_SIZE;
    var DEFAULT = 0;
    var DEFLATING = 1;
    var GET_BLOB_DATA = 2;
    var Sender = class _Sender {
      /**
       * Creates a Sender instance.
       *
       * @param {Duplex} socket The connection socket
       * @param {Object} [extensions] An object containing the negotiated extensions
       * @param {Function} [generateMask] The function used to generate the masking
       *     key
       */
      constructor(socket, extensions, generateMask) {
        this._extensions = extensions || {};
        if (generateMask) {
          this._generateMask = generateMask;
          this._maskBuffer = Buffer.alloc(4);
        }
        this._socket = socket;
        this._firstFragment = true;
        this._compress = false;
        this._bufferedBytes = 0;
        this._queue = [];
        this._state = DEFAULT;
        this.onerror = NOOP;
        this[kWebSocket] = void 0;
      }
      /**
       * Frames a piece of data according to the HyBi WebSocket protocol.
       *
       * @param {(Buffer|String)} data The data to frame
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @return {(Buffer|String)[]} The framed data
       * @public
       */
      static frame(data, options) {
        let mask;
        let merge = false;
        let offset = 2;
        let skipMasking = false;
        if (options.mask) {
          mask = options.maskBuffer || maskBuffer;
          if (options.generateMask) {
            options.generateMask(mask);
          } else {
            if (randomPoolPointer === RANDOM_POOL_SIZE) {
              if (randomPool === void 0) {
                randomPool = Buffer.alloc(RANDOM_POOL_SIZE);
              }
              randomFillSync(randomPool, 0, RANDOM_POOL_SIZE);
              randomPoolPointer = 0;
            }
            mask[0] = randomPool[randomPoolPointer++];
            mask[1] = randomPool[randomPoolPointer++];
            mask[2] = randomPool[randomPoolPointer++];
            mask[3] = randomPool[randomPoolPointer++];
          }
          skipMasking = (mask[0] | mask[1] | mask[2] | mask[3]) === 0;
          offset = 6;
        }
        let dataLength;
        if (typeof data === "string") {
          if ((!options.mask || skipMasking) && options[kByteLength] !== void 0) {
            dataLength = options[kByteLength];
          } else {
            data = Buffer.from(data);
            dataLength = data.length;
          }
        } else {
          dataLength = data.length;
          merge = options.mask && options.readOnly && !skipMasking;
        }
        let payloadLength = dataLength;
        if (dataLength >= 65536) {
          offset += 8;
          payloadLength = 127;
        } else if (dataLength > 125) {
          offset += 2;
          payloadLength = 126;
        }
        const target = Buffer.allocUnsafe(merge ? dataLength + offset : offset);
        target[0] = options.fin ? options.opcode | 128 : options.opcode;
        if (options.rsv1) target[0] |= 64;
        target[1] = payloadLength;
        if (payloadLength === 126) {
          target.writeUInt16BE(dataLength, 2);
        } else if (payloadLength === 127) {
          target[2] = target[3] = 0;
          target.writeUIntBE(dataLength, 4, 6);
        }
        if (!options.mask) {
          return dataLength ? [target, data] : [target];
        }
        target[1] |= 128;
        target[offset - 4] = mask[0];
        target[offset - 3] = mask[1];
        target[offset - 2] = mask[2];
        target[offset - 1] = mask[3];
        if (!dataLength) return [target];
        if (skipMasking) return [target, data];
        if (merge) {
          applyMask(data, mask, target, offset, dataLength);
          return [target];
        }
        applyMask(data, mask, data, 0, dataLength);
        return [target, data];
      }
      /**
       * Sends a close message to the other peer.
       *
       * @param {Number} [code] The status code component of the body
       * @param {(String|Buffer)} [data] The message component of the body
       * @param {Boolean} [mask=false] Specifies whether or not to mask the message
       * @param {Function} [cb] Callback
       * @public
       */
      close(code, data, mask, cb) {
        let buf;
        if (code === void 0) {
          buf = EMPTY_BUFFER;
        } else if (typeof code !== "number" || !isValidStatusCode(code)) {
          throw new TypeError("First argument must be a valid error code number");
        } else if (data === void 0 || !data.length) {
          buf = Buffer.allocUnsafe(2);
          buf.writeUInt16BE(code, 0);
        } else {
          const length = Buffer.byteLength(data);
          if (length > 123) {
            throw new RangeError("The message must not be greater than 123 bytes");
          }
          buf = Buffer.allocUnsafe(2 + length);
          buf.writeUInt16BE(code, 0);
          if (typeof data === "string") {
            buf.write(data, 2);
          } else if (isUint8Array(data)) {
            buf.set(data, 2);
          } else {
            throw new TypeError("Second argument must be a string or a Uint8Array");
          }
        }
        const options = {
          [kByteLength]: buf.length,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 8,
          readOnly: false,
          rsv1: false
        };
        if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, buf, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(buf, options), cb);
        }
      }
      /**
       * Sends a ping message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      ping(data, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 9,
          readOnly,
          rsv1: false
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, false, options, cb]);
          } else {
            this.getBlobData(data, false, options, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(data, options), cb);
        }
      }
      /**
       * Sends a pong message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      pong(data, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 10,
          readOnly,
          rsv1: false
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, false, options, cb]);
          } else {
            this.getBlobData(data, false, options, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(data, options), cb);
        }
      }
      /**
       * Sends a data message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Object} options Options object
       * @param {Boolean} [options.binary=false] Specifies whether `data` is binary
       *     or text
       * @param {Boolean} [options.compress=false] Specifies whether or not to
       *     compress `data`
       * @param {Boolean} [options.fin=false] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Function} [cb] Callback
       * @public
       */
      send(data, options, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate.extensionName];
        let opcode = options.binary ? 2 : 1;
        let rsv1 = options.compress;
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (this._firstFragment) {
          this._firstFragment = false;
          if (rsv1 && perMessageDeflate && perMessageDeflate.params[perMessageDeflate._isServer ? "server_no_context_takeover" : "client_no_context_takeover"]) {
            rsv1 = byteLength >= perMessageDeflate._threshold;
          }
          this._compress = rsv1;
        } else {
          rsv1 = false;
          opcode = 0;
        }
        if (options.fin) this._firstFragment = true;
        const opts = {
          [kByteLength]: byteLength,
          fin: options.fin,
          generateMask: this._generateMask,
          mask: options.mask,
          maskBuffer: this._maskBuffer,
          opcode,
          readOnly,
          rsv1
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, this._compress, opts, cb]);
          } else {
            this.getBlobData(data, this._compress, opts, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, this._compress, opts, cb]);
        } else {
          this.dispatch(data, this._compress, opts, cb);
        }
      }
      /**
       * Gets the contents of a blob as binary data.
       *
       * @param {Blob} blob The blob
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     the data
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      getBlobData(blob, compress, options, cb) {
        this._bufferedBytes += options[kByteLength];
        this._state = GET_BLOB_DATA;
        blob.arrayBuffer().then((arrayBuffer) => {
          if (this._socket.destroyed) {
            const err = new Error(
              "The socket was closed while the blob was being read"
            );
            process.nextTick(callCallbacks, this, err, cb);
            return;
          }
          this._bufferedBytes -= options[kByteLength];
          const data = toBuffer(arrayBuffer);
          if (!compress) {
            this._state = DEFAULT;
            this.sendFrame(_Sender.frame(data, options), cb);
            this.dequeue();
          } else {
            this.dispatch(data, compress, options, cb);
          }
        }).catch((err) => {
          process.nextTick(onError, this, err, cb);
        });
      }
      /**
       * Dispatches a message.
       *
       * @param {(Buffer|String)} data The message to send
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     `data`
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      dispatch(data, compress, options, cb) {
        if (!compress) {
          this.sendFrame(_Sender.frame(data, options), cb);
          return;
        }
        const perMessageDeflate = this._extensions[PerMessageDeflate.extensionName];
        this._bufferedBytes += options[kByteLength];
        this._state = DEFLATING;
        perMessageDeflate.compress(data, options.fin, (_, buf) => {
          if (this._socket.destroyed) {
            const err = new Error(
              "The socket was closed while data was being compressed"
            );
            callCallbacks(this, err, cb);
            return;
          }
          this._bufferedBytes -= options[kByteLength];
          this._state = DEFAULT;
          options.readOnly = false;
          this.sendFrame(_Sender.frame(buf, options), cb);
          this.dequeue();
        });
      }
      /**
       * Executes queued send operations.
       *
       * @private
       */
      dequeue() {
        while (this._state === DEFAULT && this._queue.length) {
          const params = this._queue.shift();
          this._bufferedBytes -= params[3][kByteLength];
          Reflect.apply(params[0], this, params.slice(1));
        }
      }
      /**
       * Enqueues a send operation.
       *
       * @param {Array} params Send operation parameters.
       * @private
       */
      enqueue(params) {
        this._bufferedBytes += params[3][kByteLength];
        this._queue.push(params);
      }
      /**
       * Sends a frame.
       *
       * @param {(Buffer | String)[]} list The frame to send
       * @param {Function} [cb] Callback
       * @private
       */
      sendFrame(list, cb) {
        if (list.length === 2) {
          this._socket.cork();
          this._socket.write(list[0]);
          this._socket.write(list[1], cb);
          this._socket.uncork();
        } else {
          this._socket.write(list[0], cb);
        }
      }
    };
    module2.exports = Sender;
    function callCallbacks(sender, err, cb) {
      if (typeof cb === "function") cb(err);
      for (let i = 0; i < sender._queue.length; i++) {
        const params = sender._queue[i];
        const callback = params[params.length - 1];
        if (typeof callback === "function") callback(err);
      }
    }
    function onError(sender, err, cb) {
      callCallbacks(sender, err, cb);
      sender.onerror(err);
    }
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/event-target.js
var require_event_target = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/event-target.js"(exports2, module2) {
    "use strict";
    var { kForOnEventAttribute, kListener } = require_constants();
    var kCode = /* @__PURE__ */ Symbol("kCode");
    var kData = /* @__PURE__ */ Symbol("kData");
    var kError = /* @__PURE__ */ Symbol("kError");
    var kMessage = /* @__PURE__ */ Symbol("kMessage");
    var kReason = /* @__PURE__ */ Symbol("kReason");
    var kTarget = /* @__PURE__ */ Symbol("kTarget");
    var kType = /* @__PURE__ */ Symbol("kType");
    var kWasClean = /* @__PURE__ */ Symbol("kWasClean");
    var Event = class {
      /**
       * Create a new `Event`.
       *
       * @param {String} type The name of the event
       * @throws {TypeError} If the `type` argument is not specified
       */
      constructor(type) {
        this[kTarget] = null;
        this[kType] = type;
      }
      /**
       * @type {*}
       */
      get target() {
        return this[kTarget];
      }
      /**
       * @type {String}
       */
      get type() {
        return this[kType];
      }
    };
    Object.defineProperty(Event.prototype, "target", { enumerable: true });
    Object.defineProperty(Event.prototype, "type", { enumerable: true });
    var CloseEvent = class extends Event {
      /**
       * Create a new `CloseEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {Number} [options.code=0] The status code explaining why the
       *     connection was closed
       * @param {String} [options.reason=''] A human-readable string explaining why
       *     the connection was closed
       * @param {Boolean} [options.wasClean=false] Indicates whether or not the
       *     connection was cleanly closed
       */
      constructor(type, options = {}) {
        super(type);
        this[kCode] = options.code === void 0 ? 0 : options.code;
        this[kReason] = options.reason === void 0 ? "" : options.reason;
        this[kWasClean] = options.wasClean === void 0 ? false : options.wasClean;
      }
      /**
       * @type {Number}
       */
      get code() {
        return this[kCode];
      }
      /**
       * @type {String}
       */
      get reason() {
        return this[kReason];
      }
      /**
       * @type {Boolean}
       */
      get wasClean() {
        return this[kWasClean];
      }
    };
    Object.defineProperty(CloseEvent.prototype, "code", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "reason", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "wasClean", { enumerable: true });
    var ErrorEvent = class extends Event {
      /**
       * Create a new `ErrorEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.error=null] The error that generated this event
       * @param {String} [options.message=''] The error message
       */
      constructor(type, options = {}) {
        super(type);
        this[kError] = options.error === void 0 ? null : options.error;
        this[kMessage] = options.message === void 0 ? "" : options.message;
      }
      /**
       * @type {*}
       */
      get error() {
        return this[kError];
      }
      /**
       * @type {String}
       */
      get message() {
        return this[kMessage];
      }
    };
    Object.defineProperty(ErrorEvent.prototype, "error", { enumerable: true });
    Object.defineProperty(ErrorEvent.prototype, "message", { enumerable: true });
    var MessageEvent = class extends Event {
      /**
       * Create a new `MessageEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.data=null] The message content
       */
      constructor(type, options = {}) {
        super(type);
        this[kData] = options.data === void 0 ? null : options.data;
      }
      /**
       * @type {*}
       */
      get data() {
        return this[kData];
      }
    };
    Object.defineProperty(MessageEvent.prototype, "data", { enumerable: true });
    var EventTarget = {
      /**
       * Register an event listener.
       *
       * @param {String} type A string representing the event type to listen for
       * @param {(Function|Object)} handler The listener to add
       * @param {Object} [options] An options object specifies characteristics about
       *     the event listener
       * @param {Boolean} [options.once=false] A `Boolean` indicating that the
       *     listener should be invoked at most once after being added. If `true`,
       *     the listener would be automatically removed when invoked.
       * @public
       */
      addEventListener(type, handler, options = {}) {
        for (const listener of this.listeners(type)) {
          if (!options[kForOnEventAttribute] && listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            return;
          }
        }
        let wrapper;
        if (type === "message") {
          wrapper = function onMessage(data, isBinary) {
            const event = new MessageEvent("message", {
              data: isBinary ? data : data.toString()
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "close") {
          wrapper = function onClose(code, message) {
            const event = new CloseEvent("close", {
              code,
              reason: message.toString(),
              wasClean: this._closeFrameReceived && this._closeFrameSent
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "error") {
          wrapper = function onError(error) {
            const event = new ErrorEvent("error", {
              error,
              message: error.message
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "open") {
          wrapper = function onOpen() {
            const event = new Event("open");
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else {
          return;
        }
        wrapper[kForOnEventAttribute] = !!options[kForOnEventAttribute];
        wrapper[kListener] = handler;
        if (options.once) {
          this.once(type, wrapper);
        } else {
          this.on(type, wrapper);
        }
      },
      /**
       * Remove an event listener.
       *
       * @param {String} type A string representing the event type to remove
       * @param {(Function|Object)} handler The listener to remove
       * @public
       */
      removeEventListener(type, handler) {
        for (const listener of this.listeners(type)) {
          if (listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            this.removeListener(type, listener);
            break;
          }
        }
      }
    };
    module2.exports = {
      CloseEvent,
      ErrorEvent,
      Event,
      EventTarget,
      MessageEvent
    };
    function callListener(listener, thisArg, event) {
      if (typeof listener === "object" && listener.handleEvent) {
        listener.handleEvent.call(listener, event);
      } else {
        listener.call(thisArg, event);
      }
    }
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/extension.js
var require_extension = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/extension.js"(exports2, module2) {
    "use strict";
    var { tokenChars } = require_validation();
    function push(dest, name, elem) {
      if (dest[name] === void 0) dest[name] = [elem];
      else dest[name].push(elem);
    }
    function parse(header) {
      const offers = /* @__PURE__ */ Object.create(null);
      let params = /* @__PURE__ */ Object.create(null);
      let mustUnescape = false;
      let isEscaping = false;
      let inQuotes = false;
      let extensionName;
      let paramName;
      let start = -1;
      let code = -1;
      let end = -1;
      let i = 0;
      for (; i < header.length; i++) {
        code = header.charCodeAt(i);
        if (extensionName === void 0) {
          if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (i !== 0 && (code === 32 || code === 9)) {
            if (end === -1 && start !== -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            const name = header.slice(start, end);
            if (code === 44) {
              push(offers, name, params);
              params = /* @__PURE__ */ Object.create(null);
            } else {
              extensionName = name;
            }
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        } else if (paramName === void 0) {
          if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (code === 32 || code === 9) {
            if (end === -1 && start !== -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            push(params, header.slice(start, end), true);
            if (code === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            start = end = -1;
          } else if (code === 61 && start !== -1 && end === -1) {
            paramName = header.slice(start, i);
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        } else {
          if (isEscaping) {
            if (tokenChars[code] !== 1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (start === -1) start = i;
            else if (!mustUnescape) mustUnescape = true;
            isEscaping = false;
          } else if (inQuotes) {
            if (tokenChars[code] === 1) {
              if (start === -1) start = i;
            } else if (code === 34 && start !== -1) {
              inQuotes = false;
              end = i;
            } else if (code === 92) {
              isEscaping = true;
            } else {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
          } else if (code === 34 && header.charCodeAt(i - 1) === 61) {
            inQuotes = true;
          } else if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (start !== -1 && (code === 32 || code === 9)) {
            if (end === -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            let value = header.slice(start, end);
            if (mustUnescape) {
              value = value.replace(/\\/g, "");
              mustUnescape = false;
            }
            push(params, paramName, value);
            if (code === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            paramName = void 0;
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        }
      }
      if (start === -1 || inQuotes || code === 32 || code === 9) {
        throw new SyntaxError("Unexpected end of input");
      }
      if (end === -1) end = i;
      const token = header.slice(start, end);
      if (extensionName === void 0) {
        push(offers, token, params);
      } else {
        if (paramName === void 0) {
          push(params, token, true);
        } else if (mustUnescape) {
          push(params, paramName, token.replace(/\\/g, ""));
        } else {
          push(params, paramName, token);
        }
        push(offers, extensionName, params);
      }
      return offers;
    }
    function format(extensions) {
      return Object.keys(extensions).map((extension) => {
        let configurations = extensions[extension];
        if (!Array.isArray(configurations)) configurations = [configurations];
        return configurations.map((params) => {
          return [extension].concat(
            Object.keys(params).map((k) => {
              let values = params[k];
              if (!Array.isArray(values)) values = [values];
              return values.map((v) => v === true ? k : `${k}=${v}`).join("; ");
            })
          ).join("; ");
        }).join(", ");
      }).join(", ");
    }
    module2.exports = { format, parse };
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/websocket.js
var require_websocket = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/websocket.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events");
    var https = require("https");
    var http2 = require("http");
    var net = require("net");
    var querystring = require("querystring");
    var tls = require("tls");
    var { randomBytes, createHash } = require("crypto");
    var { Duplex, Readable } = require("stream");
    var { URL } = require("url");
    var PerMessageDeflate = require_permessage_deflate();
    var Receiver = require_receiver();
    var Sender = require_sender();
    var { isBlob } = require_validation();
    var {
      BINARY_TYPES,
      CLOSE_TIMEOUT,
      EMPTY_BUFFER,
      GUID,
      kForOnEventAttribute,
      kListener,
      kStatusCode,
      kWebSocket,
      NOOP
    } = require_constants();
    var {
      EventTarget: { addEventListener, removeEventListener }
    } = require_event_target();
    var { format, parse } = require_extension();
    var { toBuffer } = require_buffer_util();
    var kAborted = /* @__PURE__ */ Symbol("kAborted");
    var protocolVersions = [8, 13];
    var readyStates = ["CONNECTING", "OPEN", "CLOSING", "CLOSED"];
    var subprotocolRegex = /^[!#$%&'*+\-.0-9A-Z^_`|a-z~]+$/;
    var WebSocket = class _WebSocket extends EventEmitter {
      /**
       * Create a new `WebSocket`.
       *
       * @param {(String|URL)} address The URL to which to connect
       * @param {(String|String[])} [protocols] The subprotocols
       * @param {Object} [options] Connection options
       */
      constructor(address, protocols, options) {
        super();
        this._binaryType = BINARY_TYPES[0];
        this._closeCode = 1006;
        this._closeFrameReceived = false;
        this._closeFrameSent = false;
        this._closeMessage = EMPTY_BUFFER;
        this._closeTimer = null;
        this._errorEmitted = false;
        this._extensions = {};
        this._paused = false;
        this._protocol = "";
        this._readyState = _WebSocket.CONNECTING;
        this._receiver = null;
        this._sender = null;
        this._socket = null;
        if (address !== null) {
          this._bufferedAmount = 0;
          this._isServer = false;
          this._redirects = 0;
          if (protocols === void 0) {
            if (!options || options.protocols === void 0) {
              protocols = [];
            } else if (Array.isArray(options.protocols)) {
              protocols = options.protocols;
            } else {
              protocols = [options.protocols];
            }
          } else if (!Array.isArray(protocols)) {
            if (typeof protocols === "object" && protocols !== null) {
              options = protocols;
              if (options.protocols === void 0) {
                protocols = [];
              } else if (Array.isArray(options.protocols)) {
                protocols = options.protocols;
              } else {
                protocols = [options.protocols];
              }
            } else {
              protocols = [protocols];
            }
          }
          options = initAsClient(this, address, protocols, options);
        } else {
          this._isServer = true;
        }
        if (options.autoPong) {
          this._autoPong = true;
          this._autoPongComplete = () => autoPongComplete(this);
          this._pendingAutoPongs = 0;
          this._maxPendingAutoPongs = options.maxPendingAutoPongs | 0;
        }
        this._closeTimeout = options.closeTimeout;
      }
      /**
       * For historical reasons, the custom "nodebuffer" type is used by the default
       * instead of "blob".
       *
       * @type {String}
       */
      get binaryType() {
        return this._binaryType;
      }
      set binaryType(type) {
        if (!BINARY_TYPES.includes(type)) return;
        this._binaryType = type;
        if (this._receiver) this._receiver._binaryType = type;
      }
      /**
       * @type {Number}
       */
      get bufferedAmount() {
        if (!this._socket) return this._bufferedAmount;
        return this._socket._writableState.length + this._sender._bufferedBytes;
      }
      /**
       * @type {String}
       */
      get extensions() {
        return Object.keys(this._extensions).join();
      }
      /**
       * @type {Boolean}
       */
      get isPaused() {
        return this._paused;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onclose() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onerror() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onopen() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onmessage() {
        return null;
      }
      /**
       * @type {String}
       */
      get protocol() {
        return this._protocol;
      }
      /**
       * @type {Number}
       */
      get readyState() {
        return this._readyState;
      }
      /**
       * @type {String}
       */
      get url() {
        return this._url;
      }
      /**
       * Set up the socket and the internal resources.
       *
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Object} options Options object
       * @param {Boolean} [options.allowSynchronousEvents=false] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message size
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @private
       */
      setSocket(socket, head, options) {
        const receiver = new Receiver({
          allowSynchronousEvents: options.allowSynchronousEvents,
          binaryType: this.binaryType,
          extensions: this._extensions,
          isServer: this._isServer,
          maxBufferedChunks: options.maxBufferedChunks,
          maxFragments: options.maxFragments,
          maxPayload: options.maxPayload,
          skipUTF8Validation: options.skipUTF8Validation
        });
        const sender = new Sender(socket, this._extensions, options.generateMask);
        this._receiver = receiver;
        this._sender = sender;
        this._socket = socket;
        receiver[kWebSocket] = this;
        sender[kWebSocket] = this;
        socket[kWebSocket] = this;
        receiver.on("conclude", receiverOnConclude);
        receiver.on("drain", receiverOnDrain);
        receiver.on("error", receiverOnError);
        receiver.on("message", receiverOnMessage);
        receiver.on("ping", receiverOnPing);
        receiver.on("pong", receiverOnPong);
        sender.onerror = senderOnError;
        if (socket.setTimeout) socket.setTimeout(0);
        if (socket.setNoDelay) socket.setNoDelay();
        if (head.length > 0) socket.unshift(head);
        socket.on("close", socketOnClose);
        socket.on("data", socketOnData);
        socket.on("end", socketOnEnd);
        socket.on("error", socketOnError);
        this._readyState = _WebSocket.OPEN;
        this.emit("open");
      }
      /**
       * Emit the `'close'` event.
       *
       * @private
       */
      emitClose() {
        if (!this._socket) {
          this._readyState = _WebSocket.CLOSED;
          this.emit("close", this._closeCode, this._closeMessage);
          return;
        }
        if (this._extensions[PerMessageDeflate.extensionName]) {
          this._extensions[PerMessageDeflate.extensionName].cleanup();
        }
        this._receiver.removeAllListeners();
        this._readyState = _WebSocket.CLOSED;
        this.emit("close", this._closeCode, this._closeMessage);
      }
      /**
       * Start a closing handshake.
       *
       *          +----------+   +-----------+   +----------+
       *     - - -|ws.close()|-->|close frame|-->|ws.close()|- - -
       *    |     +----------+   +-----------+   +----------+     |
       *          +----------+   +-----------+         |
       * CLOSING  |ws.close()|<--|close frame|<--+-----+       CLOSING
       *          +----------+   +-----------+   |
       *    |           |                        |   +---+        |
       *                +------------------------+-->|fin| - - - -
       *    |         +---+                      |   +---+
       *     - - - - -|fin|<---------------------+
       *              +---+
       *
       * @param {Number} [code] Status code explaining why the connection is closing
       * @param {(String|Buffer)} [data] The reason why the connection is
       *     closing
       * @public
       */
      close(code, data) {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this.readyState === _WebSocket.CLOSING) {
          if (this._closeFrameSent && (this._closeFrameReceived || this._receiver._writableState.errorEmitted)) {
            this._socket.end();
          }
          return;
        }
        this._sender.close(code, data, !this._isServer, (err) => {
          if (err) return;
          this._closeFrameSent = true;
          if (this._closeFrameReceived || this._receiver._writableState.errorEmitted) {
            this._socket.end();
          }
        });
        this._readyState = _WebSocket.CLOSING;
        setCloseTimer(this);
      }
      /**
       * Pause the socket.
       *
       * @public
       */
      pause() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = true;
        this._socket.pause();
      }
      /**
       * Send a ping.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the ping is sent
       * @public
       */
      ping(data, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data === "function") {
          cb = data;
          data = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.ping(data || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Send a pong.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the pong is sent
       * @public
       */
      pong(data, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data === "function") {
          cb = data;
          data = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.pong(data || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Resume the socket.
       *
       * @public
       */
      resume() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = false;
        if (!this._receiver._writableState.needDrain) this._socket.resume();
      }
      /**
       * Send a data message.
       *
       * @param {*} data The message to send
       * @param {Object} [options] Options object
       * @param {Boolean} [options.binary] Specifies whether `data` is binary or
       *     text
       * @param {Boolean} [options.compress] Specifies whether or not to compress
       *     `data`
       * @param {Boolean} [options.fin=true] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when data is written out
       * @public
       */
      send(data, options, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof options === "function") {
          cb = options;
          options = {};
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        const opts = {
          binary: typeof data !== "string",
          mask: !this._isServer,
          compress: true,
          fin: true,
          ...options
        };
        if (!this._extensions[PerMessageDeflate.extensionName]) {
          opts.compress = false;
        }
        this._sender.send(data || EMPTY_BUFFER, opts, cb);
      }
      /**
       * Forcibly close the connection.
       *
       * @public
       */
      terminate() {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this._socket) {
          this._readyState = _WebSocket.CLOSING;
          this._socket.destroy();
        }
      }
    };
    Object.defineProperty(WebSocket, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket.prototype, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket.prototype, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket.prototype, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    Object.defineProperty(WebSocket.prototype, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    [
      "binaryType",
      "bufferedAmount",
      "extensions",
      "isPaused",
      "protocol",
      "readyState",
      "url"
    ].forEach((property) => {
      Object.defineProperty(WebSocket.prototype, property, { enumerable: true });
    });
    ["open", "error", "close", "message"].forEach((method) => {
      Object.defineProperty(WebSocket.prototype, `on${method}`, {
        enumerable: true,
        get() {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) return listener[kListener];
          }
          return null;
        },
        set(handler) {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) {
              this.removeListener(method, listener);
              break;
            }
          }
          if (typeof handler !== "function") return;
          this.addEventListener(method, handler, {
            [kForOnEventAttribute]: true
          });
        }
      });
    });
    WebSocket.prototype.addEventListener = addEventListener;
    WebSocket.prototype.removeEventListener = removeEventListener;
    module2.exports = WebSocket;
    function initAsClient(websocket, address, protocols, options) {
      const opts = {
        allowSynchronousEvents: true,
        autoPong: true,
        closeTimeout: CLOSE_TIMEOUT,
        protocolVersion: protocolVersions[1],
        maxBufferedChunks: 256 * 1024,
        maxFragments: 16 * 1024,
        maxPayload: 100 * 1024 * 1024,
        maxPendingAutoPongs: 60,
        skipUTF8Validation: false,
        perMessageDeflate: true,
        followRedirects: false,
        maxRedirects: 10,
        ...options,
        socketPath: void 0,
        hostname: void 0,
        protocol: void 0,
        protocols: void 0,
        timeout: void 0,
        method: "GET",
        host: void 0,
        path: void 0,
        port: void 0
      };
      if (!protocolVersions.includes(opts.protocolVersion)) {
        throw new RangeError(
          `Unsupported protocol version: ${opts.protocolVersion} (supported versions: ${protocolVersions.join(", ")})`
        );
      }
      let parsedUrl;
      if (address instanceof URL) {
        parsedUrl = address;
      } else {
        try {
          parsedUrl = new URL(address);
        } catch {
          throw new SyntaxError(`Invalid URL: ${address}`);
        }
      }
      if (parsedUrl.protocol === "http:" || parsedUrl.protocol === "https:") {
        parsedUrl = new URL(parsedUrl);
        parsedUrl.protocol = parsedUrl.protocol === "http:" ? "ws:" : "wss:";
      }
      websocket._url = parsedUrl.href;
      const isSecure = parsedUrl.protocol === "wss:";
      const isIpcUrl = parsedUrl.protocol === "ws+unix:";
      let invalidUrlMessage;
      if (parsedUrl.protocol !== "ws:" && !isSecure && !isIpcUrl) {
        invalidUrlMessage = `The URL's protocol must be one of "ws:", "wss:", "http:", "https:", or "ws+unix:"`;
      } else if (isIpcUrl && !parsedUrl.pathname) {
        invalidUrlMessage = "The URL's pathname is empty";
      } else if (parsedUrl.hash) {
        invalidUrlMessage = "The URL contains a fragment identifier";
      }
      if (invalidUrlMessage) {
        const err = new SyntaxError(invalidUrlMessage);
        if (websocket._redirects === 0) {
          throw err;
        } else {
          emitErrorAndClose(websocket, err);
          return;
        }
      }
      const defaultPort = isSecure ? 443 : 80;
      const key = randomBytes(16).toString("base64");
      const request = isSecure ? https.request : http2.request;
      const protocolSet = /* @__PURE__ */ new Set();
      let perMessageDeflate;
      opts.createConnection = opts.createConnection || (isSecure ? tlsConnect : netConnect);
      opts.defaultPort = opts.defaultPort || defaultPort;
      opts.port = parsedUrl.port || defaultPort;
      opts.host = parsedUrl.hostname.startsWith("[") ? parsedUrl.hostname.slice(1, -1) : parsedUrl.hostname;
      opts.headers = {
        ...opts.headers,
        "Sec-WebSocket-Version": opts.protocolVersion,
        "Sec-WebSocket-Key": key,
        Connection: "Upgrade",
        Upgrade: "websocket"
      };
      opts.path = parsedUrl.pathname + parsedUrl.search;
      opts.timeout = opts.handshakeTimeout;
      if (opts.perMessageDeflate) {
        perMessageDeflate = new PerMessageDeflate({
          ...opts.perMessageDeflate,
          isServer: false,
          maxPayload: opts.maxPayload
        });
        opts.headers["Sec-WebSocket-Extensions"] = format({
          [PerMessageDeflate.extensionName]: perMessageDeflate.offer()
        });
      }
      if (protocols.length) {
        for (const protocol of protocols) {
          if (typeof protocol !== "string" || !subprotocolRegex.test(protocol) || protocolSet.has(protocol)) {
            throw new SyntaxError(
              "An invalid or duplicated subprotocol was specified"
            );
          }
          protocolSet.add(protocol);
        }
        opts.headers["Sec-WebSocket-Protocol"] = protocols.join(",");
      }
      if (opts.origin) {
        if (opts.protocolVersion < 13) {
          opts.headers["Sec-WebSocket-Origin"] = opts.origin;
        } else {
          opts.headers.Origin = opts.origin;
        }
      }
      if (parsedUrl.username || parsedUrl.password) {
        const username = querystring.unescape(parsedUrl.username);
        const password = querystring.unescape(parsedUrl.password);
        opts.auth = `${username}:${password}`;
      }
      if (isIpcUrl) {
        const i = opts.path.indexOf(":");
        if (i === -1) {
          opts.socketPath = opts.path;
          opts.path = "";
        } else {
          opts.socketPath = opts.path.slice(0, i);
          opts.path = opts.path.slice(i + 1);
        }
      }
      let req;
      if (opts.followRedirects) {
        if (websocket._redirects === 0) {
          websocket._originalIpc = isIpcUrl;
          websocket._originalSecure = isSecure;
          websocket._originalHostOrSocketPath = isIpcUrl ? opts.socketPath : parsedUrl.host;
          const headers = options && options.headers;
          options = { ...options, headers: {} };
          if (headers) {
            for (const [key2, value] of Object.entries(headers)) {
              options.headers[key2.toLowerCase()] = value;
            }
          }
        } else if (websocket.listenerCount("redirect") === 0) {
          const isSameHost = isIpcUrl ? websocket._originalIpc ? opts.socketPath === websocket._originalHostOrSocketPath : false : websocket._originalIpc ? false : parsedUrl.host === websocket._originalHostOrSocketPath;
          if (!isSameHost || websocket._originalSecure && !isSecure) {
            delete opts.headers.authorization;
            delete opts.headers.cookie;
            if (!isSameHost) delete opts.headers.host;
            opts.auth = void 0;
          }
        }
        if (opts.auth && !options.headers.authorization) {
          options.headers.authorization = "Basic " + Buffer.from(opts.auth).toString("base64");
        }
        try {
          req = websocket._req = request(opts);
        } catch (err) {
          if (websocket._redirects === 0) throw err;
          emitErrorAndClose(websocket, err);
          return;
        }
        if (websocket._redirects) {
          websocket.emit("redirect", websocket.url, req);
        }
      } else {
        req = websocket._req = request(opts);
      }
      if (opts.timeout) {
        req.on("timeout", () => {
          abortHandshake(websocket, req, "Opening handshake has timed out");
        });
      }
      req.on("error", (err) => {
        if (req === null || req[kAborted]) return;
        req = websocket._req = null;
        emitErrorAndClose(websocket, err);
      });
      req.on("information", (info) => {
        if (req[kAborted]) return;
        abortHandshake(
          websocket,
          req,
          `Unexpected server response: ${info.statusCode}`
        );
      });
      req.on("response", (res) => {
        if (req[kAborted]) return;
        const location = res.headers.location;
        const statusCode = res.statusCode;
        if (location && opts.followRedirects && statusCode >= 300 && statusCode < 400) {
          if (++websocket._redirects > opts.maxRedirects) {
            abortHandshake(websocket, req, "Maximum redirects exceeded");
            return;
          }
          req.abort();
          let addr;
          try {
            addr = new URL(location, address);
          } catch (e) {
            const err = new SyntaxError(`Invalid URL: ${location}`);
            emitErrorAndClose(websocket, err);
            return;
          }
          initAsClient(websocket, addr, protocols, options);
        } else if (!websocket.emit("unexpected-response", req, res)) {
          abortHandshake(
            websocket,
            req,
            `Unexpected server response: ${res.statusCode}`
          );
        }
      });
      req.on("upgrade", (res, socket, head) => {
        if (req[kAborted]) return;
        websocket.emit("upgrade", res);
        if (websocket.readyState !== WebSocket.CONNECTING) return;
        req = websocket._req = null;
        const upgrade = res.headers.upgrade;
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          abortHandshake(websocket, socket, "Invalid Upgrade header");
          return;
        }
        const digest = createHash("sha1").update(key + GUID).digest("base64");
        if (res.headers["sec-websocket-accept"] !== digest) {
          abortHandshake(websocket, socket, "Invalid Sec-WebSocket-Accept header");
          return;
        }
        const serverProt = res.headers["sec-websocket-protocol"];
        let protError;
        if (serverProt !== void 0) {
          if (!protocolSet.size) {
            protError = "Server sent a subprotocol but none was requested";
          } else if (!protocolSet.has(serverProt)) {
            protError = "Server sent an invalid subprotocol";
          }
        } else if (protocolSet.size) {
          protError = "Server sent no subprotocol";
        }
        if (protError) {
          abortHandshake(websocket, socket, protError);
          return;
        }
        if (serverProt) websocket._protocol = serverProt;
        const secWebSocketExtensions = res.headers["sec-websocket-extensions"];
        if (secWebSocketExtensions !== void 0) {
          if (!perMessageDeflate) {
            const message = "Server sent a Sec-WebSocket-Extensions header but no extension was requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          let extensions;
          try {
            extensions = parse(secWebSocketExtensions);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          const extensionNames = Object.keys(extensions);
          if (extensionNames.length !== 1 || extensionNames[0] !== PerMessageDeflate.extensionName) {
            const message = "Server indicated an extension that was not requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          try {
            perMessageDeflate.accept(extensions[PerMessageDeflate.extensionName]);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          websocket._extensions[PerMessageDeflate.extensionName] = perMessageDeflate;
        }
        websocket.setSocket(socket, head, {
          allowSynchronousEvents: opts.allowSynchronousEvents,
          generateMask: opts.generateMask,
          maxBufferedChunks: opts.maxBufferedChunks,
          maxFragments: opts.maxFragments,
          maxPayload: opts.maxPayload,
          skipUTF8Validation: opts.skipUTF8Validation
        });
      });
      if (opts.finishRequest) {
        opts.finishRequest(req, websocket);
      } else {
        req.end();
      }
      return opts;
    }
    function emitErrorAndClose(websocket, err) {
      websocket._readyState = WebSocket.CLOSING;
      websocket._errorEmitted = true;
      websocket.emit("error", err);
      websocket.emitClose();
    }
    function netConnect(options) {
      options.path = options.socketPath;
      return net.connect(options);
    }
    function tlsConnect(options) {
      options.path = void 0;
      if (!options.servername && options.servername !== "") {
        options.servername = net.isIP(options.host) ? "" : options.host;
      }
      return tls.connect(options);
    }
    function abortHandshake(websocket, stream, message) {
      websocket._readyState = WebSocket.CLOSING;
      const err = new Error(message);
      Error.captureStackTrace(err, abortHandshake);
      if (stream.setHeader) {
        stream[kAborted] = true;
        stream.abort();
        if (stream.socket && !stream.socket.destroyed) {
          stream.socket.destroy();
        }
        process.nextTick(emitErrorAndClose, websocket, err);
      } else {
        stream.destroy(err);
        stream.once("error", websocket.emit.bind(websocket, "error"));
        stream.once("close", websocket.emitClose.bind(websocket));
      }
    }
    function sendAfterClose(websocket, data, cb) {
      if (data) {
        const length = isBlob(data) ? data.size : toBuffer(data).length;
        if (websocket._socket) websocket._sender._bufferedBytes += length;
        else websocket._bufferedAmount += length;
      }
      if (cb) {
        const err = new Error(
          `WebSocket is not open: readyState ${websocket.readyState} (${readyStates[websocket.readyState]})`
        );
        process.nextTick(cb, err);
      }
    }
    function receiverOnConclude(code, reason) {
      const websocket = this[kWebSocket];
      websocket._closeFrameReceived = true;
      websocket._closeCode = code;
      if (reason.length === 0) {
        websocket._closeMessage = EMPTY_BUFFER;
      } else {
        websocket._closeMessage = Buffer.allocUnsafeSlow(reason.length);
        websocket._closeMessage.set(reason);
      }
      if (websocket._socket[kWebSocket] === void 0) return;
      websocket._socket.removeListener("data", socketOnData);
      process.nextTick(resume, websocket._socket);
      if (code === 1005) websocket.close();
      else websocket.close(code, reason);
    }
    function receiverOnDrain() {
      const websocket = this[kWebSocket];
      if (!websocket.isPaused) websocket._socket.resume();
    }
    function receiverOnError(err) {
      const websocket = this[kWebSocket];
      if (websocket._socket[kWebSocket] !== void 0) {
        websocket._socket.removeListener("data", socketOnData);
        process.nextTick(resume, websocket._socket);
        websocket.close(err[kStatusCode]);
      }
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err);
      }
    }
    function receiverOnFinish() {
      this[kWebSocket].emitClose();
    }
    function receiverOnMessage(data, isBinary) {
      this[kWebSocket].emit("message", data, isBinary);
    }
    function receiverOnPing(data) {
      const websocket = this[kWebSocket];
      if (websocket._autoPong && websocket.readyState === WebSocket.OPEN) {
        if (websocket._maxPendingAutoPongs > 0 && websocket._pendingAutoPongs >= websocket._maxPendingAutoPongs) {
          websocket.terminate();
        } else {
          websocket._pendingAutoPongs++;
          websocket.pong(data, !this._isServer, websocket._autoPongComplete);
        }
      }
      websocket.emit("ping", data);
    }
    function autoPongComplete(websocket) {
      websocket._pendingAutoPongs--;
    }
    function receiverOnPong(data) {
      this[kWebSocket].emit("pong", data);
    }
    function resume(stream) {
      stream.resume();
    }
    function senderOnError(err) {
      const websocket = this[kWebSocket];
      if (websocket.readyState === WebSocket.CLOSED) return;
      if (websocket.readyState === WebSocket.OPEN) {
        websocket._readyState = WebSocket.CLOSING;
        setCloseTimer(websocket);
      }
      this._socket.end();
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err);
      }
    }
    function setCloseTimer(websocket) {
      websocket._closeTimer = setTimeout(
        websocket._socket.destroy.bind(websocket._socket),
        websocket._closeTimeout
      );
    }
    function socketOnClose() {
      const websocket = this[kWebSocket];
      this.removeListener("close", socketOnClose);
      this.removeListener("data", socketOnData);
      this.removeListener("end", socketOnEnd);
      websocket._readyState = WebSocket.CLOSING;
      if (!this._readableState.endEmitted && !websocket._closeFrameReceived && !websocket._receiver._writableState.errorEmitted && this._readableState.length !== 0) {
        const chunk = this.read(this._readableState.length);
        websocket._receiver.write(chunk);
      }
      websocket._receiver.end();
      this[kWebSocket] = void 0;
      clearTimeout(websocket._closeTimer);
      if (websocket._receiver._writableState.finished || websocket._receiver._writableState.errorEmitted) {
        websocket.emitClose();
      } else {
        websocket._receiver.on("error", receiverOnFinish);
        websocket._receiver.on("finish", receiverOnFinish);
      }
    }
    function socketOnData(chunk) {
      if (!this[kWebSocket]._receiver.write(chunk)) {
        this.pause();
      }
    }
    function socketOnEnd() {
      const websocket = this[kWebSocket];
      websocket._readyState = WebSocket.CLOSING;
      websocket._receiver.end();
      this.end();
    }
    function socketOnError() {
      const websocket = this[kWebSocket];
      this.removeListener("error", socketOnError);
      this.on("error", NOOP);
      if (websocket) {
        websocket._readyState = WebSocket.CLOSING;
        this.destroy();
      }
    }
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/stream.js
var require_stream = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/stream.js"(exports2, module2) {
    "use strict";
    var WebSocket = require_websocket();
    var { Duplex } = require("stream");
    function emitClose(stream) {
      stream.emit("close");
    }
    function duplexOnEnd() {
      if (!this.destroyed && this._writableState.finished) {
        this.destroy();
      }
    }
    function duplexOnError(err) {
      this.removeListener("error", duplexOnError);
      this.destroy();
      if (this.listenerCount("error") === 0) {
        this.emit("error", err);
      }
    }
    function createWebSocketStream(ws, options) {
      let terminateOnDestroy = true;
      const duplex = new Duplex({
        ...options,
        autoDestroy: false,
        emitClose: false,
        objectMode: false,
        writableObjectMode: false
      });
      ws.on("message", function message(msg, isBinary) {
        const data = !isBinary && duplex._readableState.objectMode ? msg.toString() : msg;
        if (!duplex.push(data)) ws.pause();
      });
      ws.once("error", function error(err) {
        if (duplex.destroyed) return;
        terminateOnDestroy = false;
        duplex.destroy(err);
      });
      ws.once("close", function close() {
        if (duplex.destroyed) return;
        duplex.push(null);
      });
      duplex._destroy = function(err, callback) {
        if (ws.readyState === ws.CLOSED) {
          callback(err);
          process.nextTick(emitClose, duplex);
          return;
        }
        let called = false;
        ws.once("error", function error(err2) {
          called = true;
          callback(err2);
        });
        ws.once("close", function close() {
          if (!called) callback(err);
          process.nextTick(emitClose, duplex);
        });
        if (terminateOnDestroy) ws.terminate();
      };
      duplex._final = function(callback) {
        if (ws.readyState === ws.CONNECTING) {
          ws.once("open", function open() {
            duplex._final(callback);
          });
          return;
        }
        if (ws._socket === null) return;
        if (ws._socket._writableState.finished) {
          callback();
          if (duplex._readableState.endEmitted) duplex.destroy();
        } else {
          ws._socket.once("finish", function finish() {
            callback();
          });
          ws.close();
        }
      };
      duplex._read = function() {
        if (ws.isPaused) ws.resume();
      };
      duplex._write = function(chunk, encoding, callback) {
        if (ws.readyState === ws.CONNECTING) {
          ws.once("open", function open() {
            duplex._write(chunk, encoding, callback);
          });
          return;
        }
        ws.send(chunk, callback);
      };
      duplex.on("end", duplexOnEnd);
      duplex.on("error", duplexOnError);
      return duplex;
    }
    module2.exports = createWebSocketStream;
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/subprotocol.js
var require_subprotocol = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/subprotocol.js"(exports2, module2) {
    "use strict";
    var { tokenChars } = require_validation();
    function parse(header) {
      const protocols = /* @__PURE__ */ new Set();
      let start = -1;
      let end = -1;
      let i = 0;
      for (i; i < header.length; i++) {
        const code = header.charCodeAt(i);
        if (end === -1 && tokenChars[code] === 1) {
          if (start === -1) start = i;
        } else if (i !== 0 && (code === 32 || code === 9)) {
          if (end === -1 && start !== -1) end = i;
        } else if (code === 44) {
          if (start === -1) {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
          if (end === -1) end = i;
          const protocol2 = header.slice(start, end);
          if (protocols.has(protocol2)) {
            throw new SyntaxError(`The "${protocol2}" subprotocol is duplicated`);
          }
          protocols.add(protocol2);
          start = end = -1;
        } else {
          throw new SyntaxError(`Unexpected character at index ${i}`);
        }
      }
      if (start === -1 || end !== -1) {
        throw new SyntaxError("Unexpected end of input");
      }
      const protocol = header.slice(start, i);
      if (protocols.has(protocol)) {
        throw new SyntaxError(`The "${protocol}" subprotocol is duplicated`);
      }
      protocols.add(protocol);
      return protocols;
    }
    module2.exports = { parse };
  }
});

// ../batalha-naval-3d/node_modules/ws/lib/websocket-server.js
var require_websocket_server = __commonJS({
  "../batalha-naval-3d/node_modules/ws/lib/websocket-server.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events");
    var http2 = require("http");
    var { Duplex } = require("stream");
    var { createHash } = require("crypto");
    var extension = require_extension();
    var PerMessageDeflate = require_permessage_deflate();
    var subprotocol = require_subprotocol();
    var WebSocket = require_websocket();
    var { CLOSE_TIMEOUT, GUID, kWebSocket } = require_constants();
    var keyRegex = /^[+/0-9A-Za-z]{22}==$/;
    var RUNNING = 0;
    var CLOSING = 1;
    var CLOSED = 2;
    var WebSocketServer2 = class extends EventEmitter {
      /**
       * Create a `WebSocketServer` instance.
       *
       * @param {Object} options Configuration options
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Boolean} [options.autoPong=true] Specifies whether or not to
       *     automatically send a pong in response to a ping
       * @param {Number} [options.backlog=511] The maximum length of the queue of
       *     pending connections
       * @param {Boolean} [options.clientTracking=true] Specifies whether or not to
       *     track clients
       * @param {Number} [options.closeTimeout=30000] Duration in milliseconds to
       *     wait for the closing handshake to finish after `websocket.close()` is
       *     called
       * @param {Function} [options.handleProtocols] A hook to handle protocols
       * @param {String} [options.host] The hostname where to bind the server
       * @param {Number} [options.maxBufferedChunks=262144] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=16384] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=104857600] The maximum allowed message
       *     size
       * @param {Number} [options.maxPendingAutoPongs=60] The maximum number of
       *     pending automatic pongs
       * @param {Boolean} [options.noServer=false] Enable no server mode
       * @param {String} [options.path] Accept only connections matching this path
       * @param {(Boolean|Object)} [options.perMessageDeflate=false] Enable/disable
       *     permessage-deflate
       * @param {Number} [options.port] The port where to bind the server
       * @param {(http.Server|https.Server)} [options.server] A pre-created HTTP/S
       *     server to use
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @param {Function} [options.verifyClient] A hook to reject connections
       * @param {Function} [options.WebSocket=WebSocket] Specifies the `WebSocket`
       *     class to use. It must be the `WebSocket` class or class that extends it
       * @param {Function} [callback] A listener for the `listening` event
       */
      constructor(options, callback) {
        super();
        options = {
          allowSynchronousEvents: true,
          autoPong: true,
          maxBufferedChunks: 256 * 1024,
          maxFragments: 16 * 1024,
          maxPayload: 100 * 1024 * 1024,
          maxPendingAutoPongs: 60,
          skipUTF8Validation: false,
          perMessageDeflate: false,
          handleProtocols: null,
          clientTracking: true,
          closeTimeout: CLOSE_TIMEOUT,
          verifyClient: null,
          noServer: false,
          backlog: null,
          // use default (511 as implemented in net.js)
          server: null,
          host: null,
          path: null,
          port: null,
          WebSocket,
          ...options
        };
        if (options.port == null && !options.server && !options.noServer || options.port != null && (options.server || options.noServer) || options.server && options.noServer) {
          throw new TypeError(
            'One and only one of the "port", "server", or "noServer" options must be specified'
          );
        }
        if (options.port != null) {
          this._server = http2.createServer((req, res) => {
            const body = http2.STATUS_CODES[426];
            res.writeHead(426, {
              Connection: "Upgrade",
              "Content-Length": body.length,
              "Content-Type": "text/plain",
              Upgrade: "websocket"
            });
            res.end(body);
          });
          this._server.listen(
            options.port,
            options.host,
            options.backlog,
            callback
          );
        } else if (options.server) {
          this._server = options.server;
        }
        if (this._server) {
          const emitConnection = this.emit.bind(this, "connection");
          this._removeListeners = addListeners(this._server, {
            listening: this.emit.bind(this, "listening"),
            error: this.emit.bind(this, "error"),
            upgrade: (req, socket, head) => {
              this.handleUpgrade(req, socket, head, emitConnection);
            }
          });
        }
        if (options.perMessageDeflate === true) options.perMessageDeflate = {};
        if (options.clientTracking) {
          this.clients = /* @__PURE__ */ new Set();
          this._shouldEmitClose = false;
        }
        this.options = options;
        this._state = RUNNING;
      }
      /**
       * Returns the bound address, the address family name, and port of the server
       * as reported by the operating system if listening on an IP socket.
       * If the server is listening on a pipe or UNIX domain socket, the name is
       * returned as a string.
       *
       * @return {(Object|String|null)} The address of the server
       * @public
       */
      address() {
        if (this.options.noServer) {
          throw new Error('The server is operating in "noServer" mode');
        }
        if (!this._server) return null;
        return this._server.address();
      }
      /**
       * Stop the server from accepting new connections and emit the `'close'` event
       * when all existing connections are closed.
       *
       * @param {Function} [cb] A one-time listener for the `'close'` event
       * @public
       */
      close(cb) {
        if (this._state === CLOSED) {
          if (cb) {
            this.once("close", () => {
              cb(new Error("The server is not running"));
            });
          }
          process.nextTick(emitClose, this);
          return;
        }
        if (cb) this.once("close", cb);
        if (this._state === CLOSING) return;
        this._state = CLOSING;
        if (this.options.noServer || this.options.server) {
          if (this._server) {
            this._removeListeners();
            this._removeListeners = this._server = null;
          }
          if (this.clients) {
            if (!this.clients.size) {
              process.nextTick(emitClose, this);
            } else {
              this._shouldEmitClose = true;
            }
          } else {
            process.nextTick(emitClose, this);
          }
        } else {
          const server = this._server;
          this._removeListeners();
          this._removeListeners = this._server = null;
          server.close(() => {
            emitClose(this);
          });
        }
      }
      /**
       * See if a given request should be handled by this server instance.
       *
       * @param {http.IncomingMessage} req Request object to inspect
       * @return {Boolean} `true` if the request is valid, else `false`
       * @public
       */
      shouldHandle(req) {
        if (this.options.path) {
          const index = req.url.indexOf("?");
          const pathname = index !== -1 ? req.url.slice(0, index) : req.url;
          if (pathname !== this.options.path) return false;
        }
        return true;
      }
      /**
       * Handle a HTTP Upgrade request.
       *
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @public
       */
      handleUpgrade(req, socket, head, cb) {
        socket.on("error", socketOnError);
        const key = req.headers["sec-websocket-key"];
        const upgrade = req.headers.upgrade;
        const version = req.headers["sec-websocket-version"];
        if (req.method !== "GET") {
          const message = "Invalid HTTP method";
          abortHandshakeOrEmitwsClientError(this, req, socket, 405, message, {
            Allow: "GET"
          });
          return;
        }
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          const message = "Invalid Upgrade header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (key === void 0 || !keyRegex.test(key)) {
          const message = "Missing or invalid Sec-WebSocket-Key header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (version !== "13" && version !== "8") {
          const message = "Missing or invalid Sec-WebSocket-Version header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message, {
            "Sec-WebSocket-Version": "13, 8"
          });
          return;
        }
        if (!this.shouldHandle(req)) {
          abortHandshake(socket, 400);
          return;
        }
        const secWebSocketProtocol = req.headers["sec-websocket-protocol"];
        let protocols = /* @__PURE__ */ new Set();
        if (secWebSocketProtocol !== void 0) {
          try {
            protocols = subprotocol.parse(secWebSocketProtocol);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Protocol header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        const secWebSocketExtensions = req.headers["sec-websocket-extensions"];
        const extensions = {};
        if (this.options.perMessageDeflate && secWebSocketExtensions !== void 0) {
          const perMessageDeflate = new PerMessageDeflate({
            ...this.options.perMessageDeflate,
            isServer: true,
            maxPayload: this.options.maxPayload
          });
          try {
            const offers = extension.parse(secWebSocketExtensions);
            if (offers[PerMessageDeflate.extensionName]) {
              perMessageDeflate.accept(offers[PerMessageDeflate.extensionName]);
              extensions[PerMessageDeflate.extensionName] = perMessageDeflate;
            }
          } catch (err) {
            const message = "Invalid or unacceptable Sec-WebSocket-Extensions header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        if (this.options.verifyClient) {
          const info = {
            origin: req.headers[`${version === "8" ? "sec-websocket-origin" : "origin"}`],
            secure: !!(req.socket.authorized || req.socket.encrypted),
            req
          };
          if (this.options.verifyClient.length === 2) {
            this.options.verifyClient(info, (verified, code, message, headers) => {
              if (!verified) {
                return abortHandshake(socket, code || 401, message, headers);
              }
              this.completeUpgrade(
                extensions,
                key,
                protocols,
                req,
                socket,
                head,
                cb
              );
            });
            return;
          }
          if (!this.options.verifyClient(info)) return abortHandshake(socket, 401);
        }
        this.completeUpgrade(extensions, key, protocols, req, socket, head, cb);
      }
      /**
       * Upgrade the connection to WebSocket.
       *
       * @param {Object} extensions The accepted extensions
       * @param {String} key The value of the `Sec-WebSocket-Key` header
       * @param {Set} protocols The subprotocols
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @throws {Error} If called more than once with the same socket
       * @private
       */
      completeUpgrade(extensions, key, protocols, req, socket, head, cb) {
        if (!socket.readable || !socket.writable) return socket.destroy();
        if (socket[kWebSocket]) {
          throw new Error(
            "server.handleUpgrade() was called more than once with the same socket, possibly due to a misconfiguration"
          );
        }
        if (this._state > RUNNING) return abortHandshake(socket, 503);
        const digest = createHash("sha1").update(key + GUID).digest("base64");
        const headers = [
          "HTTP/1.1 101 Switching Protocols",
          "Upgrade: websocket",
          "Connection: Upgrade",
          `Sec-WebSocket-Accept: ${digest}`
        ];
        const ws = new this.options.WebSocket(null, void 0, this.options);
        if (protocols.size) {
          const protocol = this.options.handleProtocols ? this.options.handleProtocols(protocols, req) : protocols.values().next().value;
          if (protocol) {
            headers.push(`Sec-WebSocket-Protocol: ${protocol}`);
            ws._protocol = protocol;
          }
        }
        if (extensions[PerMessageDeflate.extensionName]) {
          const params = extensions[PerMessageDeflate.extensionName].params;
          const value = extension.format({
            [PerMessageDeflate.extensionName]: [params]
          });
          headers.push(`Sec-WebSocket-Extensions: ${value}`);
          ws._extensions = extensions;
        }
        this.emit("headers", headers, req);
        socket.write(headers.concat("\r\n").join("\r\n"));
        socket.removeListener("error", socketOnError);
        ws.setSocket(socket, head, {
          allowSynchronousEvents: this.options.allowSynchronousEvents,
          maxBufferedChunks: this.options.maxBufferedChunks,
          maxFragments: this.options.maxFragments,
          maxPayload: this.options.maxPayload,
          skipUTF8Validation: this.options.skipUTF8Validation
        });
        if (this.clients) {
          this.clients.add(ws);
          ws.on("close", () => {
            this.clients.delete(ws);
            if (this._shouldEmitClose && !this.clients.size) {
              process.nextTick(emitClose, this);
            }
          });
        }
        cb(ws, req);
      }
    };
    module2.exports = WebSocketServer2;
    function addListeners(server, map) {
      for (const event of Object.keys(map)) server.on(event, map[event]);
      return function removeListeners() {
        for (const event of Object.keys(map)) {
          server.removeListener(event, map[event]);
        }
      };
    }
    function emitClose(server) {
      server._state = CLOSED;
      server.emit("close");
    }
    function socketOnError() {
      this.destroy();
    }
    function abortHandshake(socket, code, message, headers) {
      message = message || http2.STATUS_CODES[code];
      headers = {
        Connection: "close",
        "Content-Type": "text/html",
        "Content-Length": Buffer.byteLength(message),
        ...headers
      };
      socket.once("finish", socket.destroy);
      socket.end(
        `HTTP/1.1 ${code} ${http2.STATUS_CODES[code]}\r
` + Object.keys(headers).map((h) => `${h}: ${headers[h]}`).join("\r\n") + "\r\n\r\n" + message
      );
    }
    function abortHandshakeOrEmitwsClientError(server, req, socket, code, message, headers) {
      if (server.listenerCount("wsClientError")) {
        const err = new Error(message);
        Error.captureStackTrace(err, abortHandshakeOrEmitwsClientError);
        server.emit("wsClientError", err, socket, req);
      } else {
        abortHandshake(socket, code, message, headers);
      }
    }
  }
});

// ../batalha-naval-3d/node_modules/ws/index.js
var require_ws = __commonJS({
  "../batalha-naval-3d/node_modules/ws/index.js"(exports2, module2) {
    "use strict";
    var createWebSocketStream = require_stream();
    var extension = require_extension();
    var PerMessageDeflate = require_permessage_deflate();
    var Receiver = require_receiver();
    var Sender = require_sender();
    var subprotocol = require_subprotocol();
    var WebSocket = require_websocket();
    var WebSocketServer2 = require_websocket_server();
    WebSocket.createWebSocketStream = createWebSocketStream;
    WebSocket.extension = extension;
    WebSocket.PerMessageDeflate = PerMessageDeflate;
    WebSocket.Receiver = Receiver;
    WebSocket.Sender = Sender;
    WebSocket.Server = WebSocketServer2;
    WebSocket.subprotocol = subprotocol;
    WebSocket.WebSocket = WebSocket;
    WebSocket.WebSocketServer = WebSocketServer2;
    module2.exports = WebSocket;
  }
});

// ../batalha-naval-3d/_tmp.js
var EMBUTIDO = { "index.html": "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", "estilo.css": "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", "jogo.js": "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", "three.min.js": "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", "estencil.woff2": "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", "texto.woff2": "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", "icone.svg": "H4sIAAAAAAACA32QvW6EMBCE+zzFaq8G/IcxEaZIdc09BAGDrRAg4Njonj5CyV1yTZrR7mg+jTTVFgbY38dp02i9X56zLMaYRp7O65AxQki2hQEhOBNf5l0jAQJSgBRYV6tpPUTXeatRCgRr3GD9973uGqlA6N04ajyRhjVcYVZXS+MtdBovCnhhhRqTAig7U3m9h3vRUyMfwowBL0JSWqpCeb0wBUwdbxHKP1zf5sw8cIIAp5bywM+C/NsgIWcfMs0JSXKgHIg/BO5yY6d5MgibX+c3o/HEi1fZipuR/Kzxa4xuMm2zaFznz6k7Go9B66cvH7oZ+XkBAAA=" };
var http = require("http");
var fs = require("fs");
var path = require("path");
var zlib = require("zlib");
var crypto = require("crypto");
var { WebSocketServer } = require_ws();
var PORTA = process.env.PORT || 3e3;
var SEG_TURNO = Number(process.env.SEGUNDOS_POR_TURNO) || 60;
var ANIM_TIRO = 3600;
var ANIM_AFUNDOU = 5600;
var ANIM_SONAR = 2600;
var TAM = [5, 4, 3, 3, 2];
var N = 10;
var TIPOS = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8", ".woff2": "font/woff2", ".svg": "image/svg+xml" };
var arquivos = {};
for (const nome of ["index.html", "estilo.css", "jogo.js", "three.min.js", "estencil.woff2", "texto.woff2", "icone.svg"]) {
  const corpo = zlib.gunzipSync(Buffer.from(EMBUTIDO[nome], "base64"));
  const ext = path.extname(nome);
  arquivos["/" + nome] = { corpo, gz: ext === ".woff2" ? null : zlib.gzipSync(corpo), tipo: TIPOS[ext], etag: '"' + crypto.createHash("sha1").update(corpo).digest("hex").slice(0, 16) + '"' };
}
arquivos["/"] = arquivos["/index.html"];
var servidor = http.createServer((req, res) => {
  const url = req.url.split("?")[0];
  if (url === "/saude") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    return res.end("ok");
  }
  const a = arquivos[url];
  if (!a) {
    res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
    return res.end("N\xE3o encontrado");
  }
  const h = { "Content-Type": a.tipo, "Cache-Control": "no-cache", ETag: a.etag, Vary: "Accept-Encoding", "X-Content-Type-Options": "nosniff" };
  if (req.headers["if-none-match"] === a.etag) {
    res.writeHead(304, h);
    return res.end();
  }
  if (a.gz && /\bgzip\b/.test(req.headers["accept-encoding"] || "")) {
    h["Content-Encoding"] = "gzip";
    res.writeHead(200, h);
    return res.end(a.gz);
  }
  res.writeHead(200, h);
  res.end(a.corpo);
});
var salas = /* @__PURE__ */ new Map();
var tokens = /* @__PURE__ */ new Map();
var LETRAS = "ACDEFHJKLMNPQRTUVWXY3479";
var sorteia = (n) => crypto.randomInt(n);
function novoCodigo() {
  let c;
  do {
    c = Array.from({ length: 4 }, () => LETRAS[sorteia(LETRAS.length)]).join("");
  } while (salas.has(c));
  return c;
}
function novoJogador(nome, cor, ws, bot) {
  return { nome, cor, ws, bot: !!bot, token: crypto.randomBytes(18).toString("hex"), navios: null, tiros: [], sonar: false, sonares: [], quer: false, vitorias: 0, caiuEm: 0 };
}
var celulas = (v) => Array.from({ length: TAM[v.t] }, (_, k) => [v.x + (v.h ? k : 0), v.y + (v.h ? 0 : k)]);
var chave = (x, y) => y * N + x;
function frotaValida(lista) {
  if (!Array.isArray(lista) || lista.length !== TAM.length) return null;
  const usado = /* @__PURE__ */ new Set(), frota = [];
  for (let t = 0; t < TAM.length; t++) {
    const b = lista[t];
    if (!b || !Number.isInteger(b.x) || !Number.isInteger(b.y)) return null;
    const v = { t, x: b.x, y: b.y, h: !!b.h };
    for (const [x, y] of celulas(v)) {
      if (x < 0 || y < 0 || x >= N || y >= N || usado.has(chave(x, y))) return null;
      usado.add(chave(x, y));
    }
    frota.push(v);
  }
  return frota;
}
function frotaSorteada() {
  for (; ; ) {
    const f = frotaValida(TAM.map((_, t) => ({ t, x: sorteia(N), y: sorteia(N), h: sorteia(2) === 1 })));
    if (f) return f;
  }
}
var levou = (sala, i) => sala.j[1 - i] ? sala.j[1 - i].tiros : [];
function afundado(v, tiros) {
  const s = new Set(tiros.filter((t) => t[2]).map((t) => chave(t[0], t[1])));
  return celulas(v).every(([x, y]) => s.has(chave(x, y)));
}
function visao(sala, i) {
  const eu = sala.j[i], ele = sala.j[1 - i];
  return {
    fase: sala.fase,
    codigo: sala.codigo,
    eu: i,
    vez: sala.vez,
    opts: sala.opts,
    venc: sala.venc,
    prazo: sala.fase === "batalha" && sala.prazo ? Math.max(0, sala.prazo - Date.now()) : null,
    j: sala.j.map((p) => p && { nome: p.nome, cor: p.cor, bot: p.bot, online: p.bot || !!p.ws, pronto: !!p.navios, quer: p.quer, v: p.vitorias }),
    minha: { navios: (eu.navios || []).map((v) => ({ ...v, af: afundado(v, levou(sala, i)) })), tiros: levou(sala, i) },
    rival: {
      navios: ele && ele.navios ? ele.navios.map((v) => ({ ...v, af: afundado(v, eu.tiros) })).filter((v) => v.af || sala.fase === "fim") : [],
      tiros: eu.tiros
    },
    sonar: eu.sonar,
    sonares: eu.sonares
  };
}
function manda(p, m) {
  if (p && p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify(m));
}
function avisa(sala, ev) {
  sala.j.forEach((p, i) => {
    if (p) manda(p, { t: "estado", ev: typeof ev === "function" ? ev(i) : ev || null, e: visao(sala, i) });
  });
}
function fecha(sala) {
  clearTimeout(sala.tTurno);
  clearTimeout(sala.tBot);
  sala.j.forEach((p) => {
    if (p) {
      tokens.delete(p.token);
      if (p.ws) p.ws.vaga = null;
    }
  });
  salas.delete(sala.codigo);
}
function agendaTurno(sala, anim) {
  clearTimeout(sala.tTurno);
  clearTimeout(sala.tBot);
  sala.prazo = null;
  if (sala.fase !== "batalha") return;
  const p = sala.j[sala.vez];
  if (p.bot) {
    sala.tBot = setTimeout(() => jogadaBot(sala), anim + 900 + sorteia(900));
    return;
  }
  if (sala.j.some((q) => !q.bot && !q.ws)) return;
  sala.prazo = Date.now() + anim + SEG_TURNO * 1e3;
  sala.tTurno = setTimeout(() => {
    const livres = casasLivres(p);
    const [x, y] = livres[sorteia(livres.length)];
    atira(sala, sala.vez, x, y);
  }, anim + SEG_TURNO * 1e3 + 400);
}
function casasLivres(p) {
  const s = new Set(p.tiros.map((t) => chave(t[0], t[1]))), r = [];
  for (let y = 0; y < N; y++) for (let x = 0; x < N; x++) if (!s.has(chave(x, y))) r.push([x, y]);
  return r;
}
function comecaPosicionar(sala) {
  sala.fase = "posicionar";
  sala.venc = null;
  sala.prazo = null;
  for (const p of sala.j) Object.assign(p, { navios: p.bot ? frotaSorteada() : null, tiros: [], sonar: !!sala.opts.sonar, sonares: [], quer: false });
}
function atira(sala, i, x, y) {
  if (sala.fase !== "batalha" || sala.vez !== i) return;
  if (!Number.isInteger(x) || !Number.isInteger(y) || x < 0 || y < 0 || x >= N || y >= N) return;
  const eu = sala.j[i], ele = sala.j[1 - i];
  if (eu.tiros.some((t) => t[0] === x && t[1] === y)) return;
  const alvo = ele.navios.find((v) => celulas(v).some((c) => c[0] === x && c[1] === y));
  eu.tiros.push([x, y, alvo ? 1 : 0]);
  const afundou = !!alvo && afundado(alvo, eu.tiros);
  const ev = { tipo: "tiro", por: i, x, y, r: afundou ? "afundou" : alvo ? "fogo" : "agua", navio: afundou ? alvo : null };
  const anim = afundou ? ANIM_AFUNDOU : ANIM_TIRO;
  if (ele.navios.every((v) => afundado(v, eu.tiros))) {
    sala.fase = "fim";
    sala.venc = i;
    eu.vitorias++;
    if (ele.bot) ele.quer = true;
    if (eu.bot) eu.quer = true;
  } else if (!(alvo && sala.opts.repete)) sala.vez = 1 - i;
  agendaTurno(sala, anim);
  avisa(sala, ev);
}
function usaSonar(sala, i, x, y) {
  const eu = sala.j[i], ele = sala.j[1 - i];
  if (sala.fase !== "batalha" || sala.vez !== i || !eu.sonar) return;
  if (!Number.isInteger(x) || !Number.isInteger(y) || x < 0 || y < 0 || x >= N || y >= N) return;
  const dados = new Set(eu.tiros.map((t) => chave(t[0], t[1])));
  let n = 0;
  for (const v of ele.navios) for (const [a, b] of celulas(v)) if (Math.abs(a - x) <= 1 && Math.abs(b - y) <= 1 && !dados.has(chave(a, b))) n++;
  eu.sonar = false;
  eu.sonares.push([x, y, n]);
  sala.vez = 1 - i;
  agendaTurno(sala, ANIM_SONAR);
  avisa(sala, (k) => k === i ? { tipo: "sonar", por: i, x, y, n } : { tipo: "sonar", por: i });
}
function jogadaBot(sala) {
  const i = sala.vez, p = sala.j[i];
  if (sala.fase !== "batalha" || !p.bot) return;
  const rival = sala.j[1 - i];
  const vivos = rival.navios.filter((v) => !afundado(v, p.tiros));
  const mortos = new Set(rival.navios.filter((v) => afundado(v, p.tiros)).flatMap(celulas).map((c) => chave(...c)));
  const dado = new Map(p.tiros.map((t) => [chave(t[0], t[1]), t[2]]));
  const peso = new Array(N * N).fill(0);
  for (const { t } of vivos) for (const h of [true, false]) for (let y = 0; y < N; y++) for (let x = 0; x < N; x++) {
    const cs = celulas({ t, x, y, h });
    const [ux, uy] = cs[cs.length - 1];
    if (ux >= N || uy >= N) continue;
    let feridas = 0, ok = true;
    for (const c of cs) {
      const k = chave(...c);
      if (dado.has(k)) {
        if (!dado.get(k) || mortos.has(k)) {
          ok = false;
          break;
        }
        feridas++;
      }
    }
    if (ok) for (const c of cs) peso[chave(...c)] += 1 + feridas * 40;
  }
  let melhor = [], m = -1;
  for (const [x, y] of casasLivres(p)) {
    const v = peso[chave(x, y)] * (0.75 + Math.random() * 0.5);
    if (v > m) {
      m = v;
      melhor = [x, y];
    }
  }
  atira(sala, i, melhor[0], melhor[1]);
}
var wss = new WebSocketServer({ server: servidor, path: "/ws", maxPayload: 4096 });
var CORES = ["#ff4b26", "#ffc52e", "#2f8cff", "#ff5fa2", "#37c871", "#9b6bff"];
var EMOJIS = ["\u{1F602}", "\u{1F631}", "\u{1F621}", "\u2764\uFE0F", "\u{1F44F}", "\u{1F4A3}"];
var limpaNome = (s) => String(s || "").replace(/[\u0000-\u001f\u007f<>]/g, "").trim().slice(0, 14) || "Capit\xE3o";
var limpaCor = (c) => CORES.includes(c) ? c : CORES[2];
function senta(ws, sala, i) {
  const p = sala.j[i];
  if (p.ws && p.ws !== ws) {
    p.ws.vaga = null;
    p.ws.close(4e3, "outra aba");
  }
  p.ws = ws;
  p.caiuEm = 0;
  ws.vaga = { sala, i };
  tokens.set(p.token, { sala, i });
  manda(p, { t: "sala", codigo: sala.codigo, token: p.token });
}
function levanta(ws) {
  const vg = ws.vaga;
  if (!vg) return;
  const { sala, i } = vg;
  manda(sala.j[1 - i], { t: "fechou", msg: sala.j[i].nome + " saiu da partida." });
  fecha(sala);
}
wss.on("connection", (ws) => {
  ws.vivo = true;
  ws.vaga = null;
  ws.fichas = 30;
  ws.erros = 0;
  ws.on("pong", () => {
    ws.vivo = true;
  });
  ws.on("error", () => {
  });
  ws.on("message", (dado) => {
    if (--ws.fichas < 0) return;
    let m;
    try {
      m = JSON.parse(dado);
    } catch {
      return;
    }
    if (!m || typeof m !== "object") return;
    const vg = ws.vaga;
    switch (m.t) {
      case "ping":
        return ws.send('{"t":"pong"}');
      case "criar": {
        if (vg) levanta(ws);
        if (salas.size >= 2e3) return ws.send(JSON.stringify({ t: "erro", msg: "Servidor cheio. Tente daqui a pouco." }));
        const sala2 = { codigo: novoCodigo(), fase: "espera", vez: 0, venc: null, prazo: null, opts: { repete: !!(m.opts && m.opts.repete), sonar: !!(m.opts && m.opts.sonar) }, j: [novoJogador(limpaNome(m.nome), limpaCor(m.cor), ws), null], nasceu: Date.now() };
        salas.set(sala2.codigo, sala2);
        senta(ws, sala2, 0);
        if (m.bot) {
          sala2.j[1] = novoJogador("Almirante Rob\xF4", sala2.j[0].cor === "#ff4b26" ? "#ffc52e" : "#ff4b26", null, true);
          sala2.vez = 0;
          comecaPosicionar(sala2);
          return avisa(sala2, { tipo: "entrou" });
        }
        return avisa(sala2);
      }
      case "entrar": {
        const cod = String(m.codigo || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 4);
        const sala2 = salas.get(cod);
        const nega = (msg) => {
          if (++ws.erros > 25) return ws.close();
          ws.send(JSON.stringify({ t: "erro", msg }));
        };
        if (!sala2) return nega("N\xE3o achei a sala " + (cod || "(vazio)") + ". Confira o c\xF3digo com seu amigo.");
        if (vg && vg.sala === sala2) return;
        if (sala2.j[1]) return nega("Essa sala j\xE1 est\xE1 com dois jogadores.");
        if (vg) levanta(ws);
        let cor = limpaCor(m.cor);
        if (cor === sala2.j[0].cor) cor = CORES.find((c) => c !== cor);
        sala2.j[1] = novoJogador(limpaNome(m.nome), cor, ws);
        sala2.vez = sorteia(2);
        senta(ws, sala2, 1);
        comecaPosicionar(sala2);
        return avisa(sala2, { tipo: "entrou" });
      }
      case "voltar": {
        const q = tokens.get(String(m.token));
        if (!q) return ws.send(JSON.stringify({ t: "semsala" }));
        if (vg && vg.sala !== q.sala) levanta(ws);
        senta(ws, q.sala, q.i);
        if (!q.sala.prazo && !(q.sala.j[q.sala.vez] && q.sala.j[q.sala.vez].bot)) agendaTurno(q.sala, 0);
        return avisa(q.sala);
      }
    }
    if (!vg) return;
    const { sala, i } = vg, eu = sala.j[i];
    switch (m.t) {
      case "frota": {
        if (sala.fase !== "posicionar" || eu.navios) return;
        const f = frotaValida(m.navios);
        if (!f) return manda(eu, { t: "erro", msg: "Posi\xE7\xE3o inv\xE1lida. Arrume a frota." });
        eu.navios = f;
        if (sala.j.every((p) => p.navios)) {
          sala.fase = "batalha";
          agendaTurno(sala, 2200);
          return avisa(sala, { tipo: "comecou" });
        }
        return avisa(sala);
      }
      case "tiro":
        return atira(sala, i, m.x, m.y);
      case "sonar":
        return usaSonar(sala, i, m.x, m.y);
      case "emoji": {
        if (!EMOJIS.includes(m.e) || Date.now() - (eu.ultEmoji || 0) < 700) return;
        eu.ultEmoji = Date.now();
        return sala.j.forEach((p) => manda(p, { t: "emoji", por: i, e: m.e }));
      }
      case "revanche":
        if (sala.fase !== "fim") return;
        eu.quer = true;
        if (sala.j.every((p) => p.quer)) {
          sala.vez = 1 - sala.venc;
          comecaPosicionar(sala);
          return avisa(sala, { tipo: "revanche" });
        }
        return avisa(sala);
      case "sair":
        return levanta(ws);
    }
  });
  ws.on("close", () => {
    const vg = ws.vaga;
    if (!vg) return;
    const p = vg.sala.j[vg.i];
    if (p.ws !== ws) return;
    p.ws = null;
    p.caiuEm = Date.now();
    clearTimeout(vg.sala.tTurno);
    vg.sala.prazo = null;
    avisa(vg.sala);
  });
});
setInterval(() => {
  for (const ws of wss.clients) ws.fichas = Math.min(30, ws.fichas + 8);
}, 1e3).unref();
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.vivo) {
      ws.terminate();
      continue;
    }
    ws.vivo = false;
    ws.ping();
  }
  const agora = Date.now();
  for (const sala of salas.values()) {
    const limite = (sala.fase === "espera" ? 20 : 6) * 6e4;
    const caido = sala.j.find((p) => p && p.caiuEm && agora - p.caiuEm > limite);
    if (caido) {
      sala.j.forEach((p) => {
        if (p !== caido) manda(p, { t: "fechou", msg: caido.nome + " caiu e n\xE3o voltou." });
      });
      fecha(sala);
    }
  }
}, 25e3).unref();
servidor.listen(PORTA, () => console.log("Batalha Naval 3D no ar na porta " + PORTA));
