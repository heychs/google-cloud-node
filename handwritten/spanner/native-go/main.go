package main

/*
#cgo CFLAGS: -I.
#define NAPI_VERSION 4
#include <node_api.h>
#include <stdlib.h>
#include <string.h>

// Forward declarations of exported Go functions wrapped as N-API callbacks
napi_value Constructor(napi_env env, napi_callback_info info);
napi_value MakeUnaryCall(napi_env env, napi_callback_info info);
napi_value MakeStreamingCall(napi_env env, napi_callback_info info);
void Finalizer(napi_env env, void* finalize_data, void* finalize_hint);

// The C callback executor for the threadsafe function
typedef struct {
    int type_flag;
    char* err_msg;
    void* bytes_data;
    size_t bytes_len;
    void* deferred;
} StreamPayload;

void CallJsCallback(napi_env env, napi_value js_cb, void* context, void* data);
napi_value DummyCallback(napi_env env, napi_callback_info info);
*/
import "C"

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"unsafe"

	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/apache/arrow/go/v18/arrow"
	"github.com/apache/arrow/go/v18/arrow/array"
	"github.com/apache/arrow/go/v18/arrow/ipc"
	"github.com/apache/arrow/go/v18/arrow/memory"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

type ProxyInstance struct {
	client *spanner.Client
}

var (
	instances      = make(map[uintptr]*ProxyInstance)
	instancesMu    sync.Mutex
	nextInstanceID uintptr = 1
)

//export Constructor
func Constructor(env C.napi_env, info C.napi_callback_info) C.napi_value {
	var this C.napi_value
	var argc C.size_t = 1
	argv := make([]C.napi_value, 1)

	C.napi_get_cb_info(env, info, &argc, &argv[0], &this, nil)

	var endpointBuf [512]C.char
	var result C.size_t
	C.napi_get_value_string_utf8(env, argv[0], &endpointBuf[0], 512, &result)
	endpoint := C.GoString(&endpointBuf[0])

	if strings.HasPrefix(endpoint, "https://") {
		endpoint = strings.TrimPrefix(endpoint, "https://")
	} else if strings.HasPrefix(endpoint, "http://") {
		endpoint = strings.TrimPrefix(endpoint, "http://")
	}

	dbPath := os.Getenv("SPANNER_DATABASE_PATH")
	if dbPath == "" {
		dbPath = "projects/dummy/instances/dummy/databases/dummy"
	}

	var opts []option.ClientOption
	if endpoint != "" && endpoint != "spanner.googleapis.com" && endpoint != "spanner.googleapis.com:443" {
		opts = append(opts, option.WithEndpoint(endpoint))
		if strings.HasPrefix(endpoint, "127.0.0.1") || strings.HasPrefix(endpoint, "localhost") {
			opts = append(opts,
				option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
				option.WithoutAuthentication(),
			)
		}
	}

	ctx := context.Background()
	client, err := spanner.NewClient(ctx, dbPath, opts...)
	if err != nil {
		C.napi_throw_error(env, nil, C.CString(err.Error()))
		return nil
	}

	instancesMu.Lock()
	instID := nextInstanceID
	nextInstanceID++
	instances[instID] = &ProxyInstance{
		client: client,
	}
	instancesMu.Unlock()



	C.napi_wrap(env, this, unsafe.Pointer(instID), (C.napi_finalize)(C.Finalizer), nil, nil)

	return this
}

//export Finalizer
func Finalizer(env C.napi_env, finalize_data unsafe.Pointer, finalize_hint unsafe.Pointer) {
	instID := uintptr(finalize_data)
	instancesMu.Lock()
	if inst, ok := instances[instID]; ok {
		inst.client.Close()
		delete(instances, instID)
	}
	instancesMu.Unlock()
}

//export MakeUnaryCall
func MakeUnaryCall(env C.napi_env, info C.napi_callback_info) C.napi_value {
	var this C.napi_value
	var argc C.size_t = 4
	argv := make([]C.napi_value, 4)

	C.napi_get_cb_info(env, info, &argc, &argv[0], &this, nil)

	var instID unsafe.Pointer
	C.napi_unwrap(env, this, &instID)

	instancesMu.Lock()
	inst := instances[uintptr(instID)]
	instancesMu.Unlock()

	var pathBuf [512]C.char
	var result C.size_t
	C.napi_get_value_string_utf8(env, argv[0], &pathBuf[0], 512, &result)
	path := C.GoString(&pathBuf[0])

	var reqData unsafe.Pointer
	var reqLen C.size_t
	C.napi_get_arraybuffer_info(env, argv[1], &reqData, &reqLen)
	reqBytes := C.GoBytes(reqData, C.int(reqLen))

	headers := parseHeaders(env, argv[2])

	var channelHint C.uint32_t
	C.napi_get_value_uint32(env, argv[3], &channelHint)





	var deferred C.napi_deferred
	var promise C.napi_value
	C.napi_create_promise(env, &deferred, &promise)

	var dummyFunc C.napi_value
	C.napi_create_function(env, nil, 0, (C.napi_callback)(C.DummyCallback), nil, &dummyFunc)

	var resourceName C.napi_value
	C.napi_create_string_utf8(env, C.CString("UnaryCall"), C.size_t(len("UnaryCall")), &resourceName)

	var tsfn C.napi_threadsafe_function
	C.napi_create_threadsafe_function(
		env,
		dummyFunc,
		nil,
		resourceName,
		0,
		1,
		nil,
		nil,
		nil,
		(C.napi_threadsafe_function_call_js)(C.CallJsCallback),
		&tsfn,
	)

	go func() {
		defer C.napi_release_threadsafe_function(tsfn, C.napi_tsfn_release)
		ctx := context.Background()
		respBytes, err := inst.client.MakeUnaryCall(ctx, path, reqBytes, headers, int(channelHint))

		payload := (*C.StreamPayload)(C.malloc(C.size_t(unsafe.Sizeof(C.StreamPayload{}))))
		payload.deferred = unsafe.Pointer(deferred)

		if err != nil {

			payload.type_flag = -1
			payload.err_msg = C.CString(err.Error())
			payload.bytes_data = nil
			payload.bytes_len = 0
		} else {

			payload.type_flag = 0
			payload.err_msg = nil
			payload.bytes_len = C.size_t(len(respBytes))
			payload.bytes_data = C.malloc(C.size_t(len(respBytes)))
			if len(respBytes) > 0 {
				C.memcpy(payload.bytes_data, unsafe.Pointer(&respBytes[0]), C.size_t(len(respBytes)))
			}
		}

		C.napi_call_threadsafe_function(tsfn, unsafe.Pointer(payload), C.napi_tsfn_blocking)
	}()

	return promise
}

//export MakeStreamingCall
func MakeStreamingCall(env C.napi_env, info C.napi_callback_info) C.napi_value {
	var this C.napi_value
	var argc C.size_t = 5
	argv := make([]C.napi_value, 5)

	C.napi_get_cb_info(env, info, &argc, &argv[0], &this, nil)

	var instID unsafe.Pointer
	C.napi_unwrap(env, this, &instID)

	instancesMu.Lock()
	inst := instances[uintptr(instID)]
	instancesMu.Unlock()



	var pathBuf [512]C.char
	var result C.size_t
	C.napi_get_value_string_utf8(env, argv[0], &pathBuf[0], 512, &result)
	path := C.GoString(&pathBuf[0])

	var reqData unsafe.Pointer
	var reqLen C.size_t
	C.napi_get_arraybuffer_info(env, argv[1], &reqData, &reqLen)
	reqBytes := C.GoBytes(reqData, C.int(reqLen))

	headers := parseHeaders(env, argv[2])

	var channelHint C.uint32_t
	C.napi_get_value_uint32(env, argv[3], &channelHint)



	jsCallback := argv[4]

	var resourceName C.napi_value
	C.napi_create_string_utf8(env, C.CString("StreamingCall"), C.size_t(len("StreamingCall")), &resourceName)

	var tsfn C.napi_threadsafe_function
	C.napi_create_threadsafe_function(
		env,
		jsCallback,
		nil,
		resourceName,
		0,
		1,
		nil,
		nil,
		nil,
		(C.napi_threadsafe_function_call_js)(C.CallJsCallback),
		&tsfn,
	)

	go func() {
		defer C.napi_release_threadsafe_function(tsfn, C.napi_tsfn_release)
		ctx := context.Background()

		if path == "/google.spanner.v1.Spanner/ExecuteStreamingSql" {
			streamExecuteSqlArrow(ctx, inst.client, reqBytes, headers, int(channelHint), tsfn)
			return
		}

		rawStr, err := inst.client.NewResumableRawStream(ctx, path, reqBytes, headers, int(channelHint))
		if err != nil {
			sendError(tsfn, err)
			return
		}
		defer rawStr.Close()

		for {
			chunkBytes, err := rawStr.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				sendError(tsfn, err)
				return
			}
			sendChunk(tsfn, 0, chunkBytes)
		}

		eofPrs := &sppb.PartialResultSet{Last: true}
		eofBytes, _ := proto.Marshal(eofPrs)
		sendChunk(tsfn, 0, eofBytes)
		sendChunk(tsfn, 0, nil)
	}()

	var undefined C.napi_value
	C.napi_get_undefined(env, &undefined)
	return undefined
}

func parseHeaders(env C.napi_env, jsHeaders C.napi_value) map[string]string {
	headers := make(map[string]string)
	var length C.uint32_t
	C.napi_get_array_length(env, jsHeaders, &length)

	for i := uint32(0); i < uint32(length); i += 2 {
		var keyVal C.napi_value
		C.napi_get_element(env, jsHeaders, C.uint32_t(i), &keyVal)
		var keyBuf [256]C.char
		var keyRes C.size_t
		C.napi_get_value_string_utf8(env, keyVal, &keyBuf[0], 256, &keyRes)
		key := C.GoString(&keyBuf[0])

		var valVal C.napi_value
		C.napi_get_element(env, jsHeaders, C.uint32_t(i+1), &valVal)
		var valBuf [1024]C.char
		var valRes C.size_t
		C.napi_get_value_string_utf8(env, valVal, &valBuf[0], 1024, &valRes)
		val := C.GoString(&valBuf[0])

		headers[key] = val
	}
	return headers
}

func createError(env C.napi_env, msg string) C.napi_value {
	var errVal C.napi_value
	var strVal C.napi_value
	C.napi_create_string_utf8(env, C.CString(msg), C.size_t(len(msg)), &strVal)
	C.napi_create_error(env, nil, strVal, &errVal)
	return errVal
}

func sendError(tsfn C.napi_threadsafe_function, err error) {
	payload := (*C.StreamPayload)(C.malloc(C.size_t(unsafe.Sizeof(C.StreamPayload{}))))
	payload.type_flag = -1
	payload.err_msg = C.CString(err.Error())
	payload.bytes_data = nil
	payload.bytes_len = 0
	C.napi_call_threadsafe_function(tsfn, unsafe.Pointer(payload), C.napi_tsfn_blocking)
}

func sendChunk(tsfn C.napi_threadsafe_function, typeFlag int, data []byte) {
	payload := (*C.StreamPayload)(C.malloc(C.size_t(unsafe.Sizeof(C.StreamPayload{}))))
	payload.type_flag = C.int(typeFlag)
	payload.err_msg = nil
	if len(data) > 0 {
		totalLen := len(data) + 1
		payload.bytes_len = C.size_t(totalLen)
		payload.bytes_data = C.malloc(C.size_t(totalLen))
		*(*byte)(payload.bytes_data) = byte(typeFlag)
		dst := unsafe.Pointer(uintptr(payload.bytes_data) + 1)
		C.memcpy(dst, unsafe.Pointer(&data[0]), C.size_t(len(data)))
	} else {
		payload.bytes_len = 0
		payload.bytes_data = nil
	}
	C.napi_call_threadsafe_function(tsfn, unsafe.Pointer(payload), C.napi_tsfn_blocking)
}

func streamExecuteSqlArrow(ctx context.Context, client *spanner.Client, requestBytes []byte, headers map[string]string, channelHint int, tsfn C.napi_threadsafe_function) {
	rawStr, err := client.NewResumableRawStream(ctx, "/google.spanner.v1.Spanner/ExecuteStreamingSql", requestBytes, headers, channelHint)
	if err != nil {
		sendError(tsfn, err)
		return
	}
	defer rawStr.Close()

	decoder := spanner.NewRowDecoder()

	var arrowSchema *arrow.Schema
	var builders []ArrowColumnBuilder
	var mem memory.Allocator = memory.NewGoAllocator()

	var carryRows []*spanner.Row


	for {
		chunkBytes, err := rawStr.Recv()
		if err == io.EOF {

			break
		}
		if err != nil {

			sendError(tsfn, err)
			return
		}


		rows, metadataBytes, err := decoder.Add(chunkBytes)
		if err != nil {
			sendError(tsfn, err)
			return
		}



		if len(metadataBytes) > 0 {
			sendChunk(tsfn, 0, metadataBytes)

			var prs sppb.PartialResultSet
			if err := proto.Unmarshal(metadataBytes, &prs); err == nil && prs.Metadata != nil && prs.Metadata.RowType != nil {
				names := make([]string, len(prs.Metadata.RowType.Fields))
				types := make([]*sppb.Type, len(prs.Metadata.RowType.Fields))
				for i, f := range prs.Metadata.RowType.Fields {
					names[i] = f.Name
					types[i] = f.Type
				}
				arrowSchema, builders = BuildArrowSchemaAndBuilders(names, types, mem)
			}
		}

		carryRows = append(carryRows, rows...)

		if arrowSchema != nil && len(carryRows) >= 1000 {
			batchBytes, err := BuildRecordBatchBytes(arrowSchema, builders, carryRows)
			if err != nil {
				sendError(tsfn, err)
				return
			}
			sendChunk(tsfn, 1, batchBytes)
			carryRows = carryRows[:0]
		}
	}

	if arrowSchema != nil && len(carryRows) > 0 {
		batchBytes, err := BuildRecordBatchBytes(arrowSchema, builders, carryRows)
		if err != nil {
			sendError(tsfn, err)
			return
		}
		sendChunk(tsfn, 1, batchBytes)
	}

	eofPrs := &sppb.PartialResultSet{Last: true}
	eofBytes, _ := proto.Marshal(eofPrs)
	sendChunk(tsfn, 0, eofBytes)
	sendChunk(tsfn, 0, nil)
}

type ArrowColumnBuilder interface {
	AppendNull()
	AppendValue(v *structpb.Value)
}

type BoolBuilder struct {
	*array.BooleanBuilder
}

func (b *BoolBuilder) AppendValue(v *structpb.Value) {
	if v == nil {
		b.AppendNull()
		return
	}
	if val, ok := v.Kind.(*structpb.Value_BoolValue); ok {
		b.Append(val.BoolValue)
	} else {
		b.AppendNull()
	}
}

type Int64Builder struct {
	*array.Int64Builder
}

func (b *Int64Builder) AppendValue(v *structpb.Value) {
	if v == nil {
		b.AppendNull()
		return
	}
	if val, ok := v.Kind.(*structpb.Value_StringValue); ok {
		if i, err := strconv.ParseInt(val.StringValue, 10, 64); err == nil {
			b.Append(i)
		} else {
			b.AppendNull()
		}
	} else {
		b.AppendNull()
	}
}

type Float64Builder struct {
	*array.Float64Builder
}

func (b *Float64Builder) AppendValue(v *structpb.Value) {
	if v == nil {
		b.AppendNull()
		return
	}
	switch val := v.Kind.(type) {
	case *structpb.Value_NumberValue:
		b.Append(val.NumberValue)
	case *structpb.Value_StringValue:
		if val.StringValue == "NaN" {
			b.Append(math.NaN())
		} else if val.StringValue == "Infinity" {
			b.Append(math.Inf(1))
		} else if val.StringValue == "-Infinity" {
			b.Append(math.Inf(-1))
		} else if f, err := strconv.ParseFloat(val.StringValue, 64); err == nil {
			b.Append(f)
		} else {
			b.AppendNull()
		}
	default:
		b.AppendNull()
	}
}

type StringBuilder struct {
	*array.StringBuilder
}

func (b *StringBuilder) AppendValue(v *structpb.Value) {
	if v == nil {
		b.AppendNull()
		return
	}
	switch val := v.Kind.(type) {
	case *structpb.Value_StringValue:
		b.Append(val.StringValue)
	case *structpb.Value_BoolValue:
		b.Append(strconv.FormatBool(val.BoolValue))
	case *structpb.Value_NumberValue:
		b.Append(strconv.FormatFloat(val.NumberValue, 'g', -1, 64))
	case *structpb.Value_ListValue:
		jsonBytes, _ := json.Marshal(val.ListValue)
		b.Append(string(jsonBytes))
	case *structpb.Value_StructValue:
		jsonBytes, _ := json.Marshal(val.StructValue)
		b.Append(string(jsonBytes))
	default:
		b.AppendNull()
	}
}

func BuildArrowSchemaAndBuilders(names []string, types []*sppb.Type, mem memory.Allocator) (*arrow.Schema, []ArrowColumnBuilder) {
	fields := make([]arrow.Field, len(names))
	builders := make([]ArrowColumnBuilder, len(names))

	for i, name := range names {
		t := types[i]
		var dt arrow.DataType
		switch t.Code {
		case sppb.TypeCode_BOOL:
			dt = arrow.FixedWidthTypes.Boolean
			builders[i] = &BoolBuilder{BooleanBuilder: array.NewBooleanBuilder(mem)}
		case sppb.TypeCode_INT64:
			dt = arrow.PrimitiveTypes.Int64
			builders[i] = &Int64Builder{Int64Builder: array.NewInt64Builder(mem)}
		case sppb.TypeCode_FLOAT64:
			dt = arrow.PrimitiveTypes.Float64
			builders[i] = &Float64Builder{Float64Builder: array.NewFloat64Builder(mem)}
		default:
			dt = arrow.BinaryTypes.String
			builders[i] = &StringBuilder{StringBuilder: array.NewStringBuilder(mem)}
		}
		fields[i] = arrow.Field{Name: name, Type: dt, Nullable: true}
	}
	return arrow.NewSchema(fields, nil), builders
}

func BuildRecordBatchBytes(schema *arrow.Schema, builders []ArrowColumnBuilder, rows []*spanner.Row) ([]byte, error) {
	for _, row := range rows {
		for colIdx, builder := range builders {
			val := row.ColumnValue(colIdx)
			builder.AppendValue(val)
		}
	}

	arrays := make([]arrow.Array, len(builders))
	for i, b := range builders {
		switch builder := b.(type) {
		case *BoolBuilder:
			arrays[i] = builder.NewBooleanArray()
		case *Int64Builder:
			arrays[i] = builder.NewInt64Array()
		case *Float64Builder:
			arrays[i] = builder.NewFloat64Array()
		case *StringBuilder:
			arrays[i] = builder.NewStringArray()
		}
		defer arrays[i].Release()
	}

	record := array.NewRecord(schema, arrays, int64(len(rows)))
	defer record.Release()

	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))

	if err := writer.Write(record); err != nil {
		_ = writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

//export napi_register_module_v1
func napi_register_module_v1(env C.napi_env, exports C.napi_value) C.napi_value {
	var proxyClass C.napi_value

	desc := []C.napi_property_descriptor{
		{
			utf8name:   C.CString("makeUnaryCall"),
			method:     (C.napi_callback)(C.MakeUnaryCall),
			attributes: C.napi_default,
		},
		{
			utf8name:   C.CString("makeStreamingCall"),
			method:     (C.napi_callback)(C.MakeStreamingCall),
			attributes: C.napi_default,
		},
	}

	C.napi_define_class(
		env,
		C.CString("NativeGrpcProxy"),
		C.NAPI_AUTO_LENGTH,
		(C.napi_callback)(C.Constructor),
		nil,
		C.size_t(len(desc)),
		&desc[0],
		&proxyClass,
	)

	C.napi_set_named_property(env, exports, C.CString("NativeGrpcProxy"), proxyClass)

	return exports
}

func main() {}
