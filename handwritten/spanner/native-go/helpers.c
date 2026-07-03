#include <node_api.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    int type_flag;
    char* err_msg;
    void* bytes_data;
    size_t bytes_len;
    void* deferred;
} StreamPayload;

void CallJsCallback(napi_env env, napi_value js_cb, void* context, void* data) {
    napi_handle_scope scope;
    napi_open_handle_scope(env, &scope);

    StreamPayload* payload = (StreamPayload*)data;

    if (payload->deferred != NULL) {
        napi_deferred deferred = (napi_deferred)payload->deferred;
        if (payload->type_flag == -1) {
            napi_value error_msg, error_val;
            napi_create_string_utf8(env, payload->err_msg, NAPI_AUTO_LENGTH, &error_msg);
            napi_create_error(env, NULL, error_msg, &error_val);
            napi_reject_deferred(env, deferred, error_val);
        } else {
            napi_value js_buf;
            void* buffer_data;
            napi_create_arraybuffer(env, payload->bytes_len, &buffer_data, &js_buf);
            memcpy(buffer_data, payload->bytes_data, payload->bytes_len);
            napi_resolve_deferred(env, deferred, js_buf);
        }
    } else {
        napi_value args[2];
        napi_value undefined;
        napi_get_undefined(env, &undefined);

        if (payload->type_flag == -1) {
            napi_value error_msg;
            napi_create_string_utf8(env, payload->err_msg, NAPI_AUTO_LENGTH, &error_msg);
            napi_create_error(env, NULL, error_msg, &args[0]);
            args[1] = undefined;
        } else {
            napi_get_null(env, &args[0]);
            if (payload->bytes_len > 0) {
                void* buffer_data;
                napi_value array_buffer;
                napi_create_arraybuffer(env, payload->bytes_len, &buffer_data, &array_buffer);
                memcpy(buffer_data, payload->bytes_data, payload->bytes_len);
                args[1] = array_buffer;
            } else {
                napi_get_null(env, &args[1]);
            }
        }

        napi_value global;
        napi_get_global(env, &global);
        napi_call_function(env, global, js_cb, 2, args, NULL);
    }

    if (payload->err_msg) free(payload->err_msg);
    if (payload->bytes_data) free(payload->bytes_data);
    free(payload);

    napi_close_handle_scope(env, scope);
}

napi_value DummyCallback(napi_env env, napi_callback_info info) {
    return NULL;
}
