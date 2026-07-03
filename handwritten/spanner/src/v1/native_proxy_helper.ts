import { Readable } from 'stream';
const path = require('path');
const addonPath = process.env.USE_GO_PROXY === 'true'
  ? '../../../native-go/native.node'
  : '../../../native/native.node';
const { NativeGrpcProxy } = require(path.resolve(__dirname, addonPath));

function serializeHeaders(metadata: any): string[] {
  const headers: string[] = [];
  if (metadata) {
    const map = metadata.getMap ? metadata.getMap() : metadata;
    for (const [key, value] of Object.entries(map)) {
      if (value !== undefined && value !== null) {
        if (Array.isArray(value)) {
          for (const val of value) {
            headers.push(key, String(val));
          }
        } else {
          headers.push(key, String(value));
        }
      }
    }
  }
  return headers;
}

function toArrayBuffer(buffer: Buffer): ArrayBuffer {
  return (buffer.buffer as ArrayBuffer).slice(buffer.byteOffset, buffer.byteOffset + buffer.byteLength);
}

let globalRoundRobinChannelHint = 0;
function getNextRoundRobinChannelHint(): number {
  return globalRoundRobinChannelHint++;
}

export function wrapStubWithNativeProxy(stub: any, service: any, endpoint: string) {
  let url = endpoint;
  if (!url.includes('://')) {
    const isLocal = url.startsWith('localhost:') || url.startsWith('127.0.0.1:') || url.includes('localhost') || url.includes('127.0.0.1');
    const scheme = isLocal ? 'http' : 'https';
    const portSuffix = url.includes(':') ? '' : ':443';
    url = `${scheme}://${url}${portSuffix}`;
  }
  const nativeProxy = new NativeGrpcProxy(url);
  
  return new Proxy(stub, {
    get(target, propKey: string | symbol) {
      if (typeof propKey !== 'string') {
        return target[propKey];
      }
      const protoMethodName = propKey.charAt(0).toUpperCase() + propKey.slice(1);
      const methodDef = service[protoMethodName];
      if (!methodDef) {
        return target[propKey];
      }
      
      const path = methodDef.path;
      
      if (methodDef.responseStream) {
        return (request: any, metadata: any, options: any) => {
          const channelHint = options?.channelHint !== undefined
            ? options.channelHint
            : getNextRoundRobinChannelHint();

          const outStream = new Readable({
            objectMode: true,
            read() {}
          });
          
          const requestBytes = toArrayBuffer(methodDef.requestSerialize(request));
          const headers = serializeHeaders(metadata);
          
          nativeProxy.makeStreamingCall(path, requestBytes, headers, channelHint, (err: any, chunkArrayBuffer: any) => {
            if (err) {
              outStream.destroy(err);
              return;
            }
            const chunk = chunkArrayBuffer ? Buffer.from(chunkArrayBuffer) : null;
            if (!chunk || chunk.length === 0) {
              outStream.push(null);
              return;
            }
            outStream.push(chunk);
          });
          
          return outStream;
        };
      }
      
      // Unary method
      return (request: any, metadata: any, options: any, callback: any) => {
        if (typeof options === 'function') {
          callback = options;
          options = {};
        }
        if (typeof metadata === 'function') {
          callback = metadata;
          metadata = undefined;
          options = {};
        }

        const channelHint = options?.channelHint !== undefined
          ? options.channelHint
          : getNextRoundRobinChannelHint();
        
        const requestBytes = toArrayBuffer(methodDef.requestSerialize(request));
        const headers = serializeHeaders(metadata);
        
        const promise = nativeProxy.makeUnaryCall(path, requestBytes, headers, channelHint).then((responseBytes: any) => {
          const response = methodDef.responseDeserialize(Buffer.from(responseBytes));
          return response;
        });

        if (typeof callback === 'function') {
          promise.then(
            res => callback(null, res),
            err => callback(err)
          );
          return;
        }

        return promise.then(res => [res, request, null]);
      };
    }
  });
}
