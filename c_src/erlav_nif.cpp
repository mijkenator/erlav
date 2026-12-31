#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <stdint.h>
#include <string>
#include <tuple>
#include <vector>

#include "include/json.hpp"
#include <erl_nif.h>

#include "mkh_avro2.hh"

using json = nlohmann::json;

std::map<int, mkh_avro2::SchemaItem*> erlav_encoders_map;
// Each distinct set of schema options has its own id.
std::map<std::tuple<std::string, bool, bool, size_t, size_t, bool>, int> erlav_schema_map;

// Guards both global maps above. BEAM schedulers can call erlav_init/1
// concurrently from different threads (nothing in OTP serializes NIF calls
// across schedulers), and plain std::map has no built-in thread safety --
// concurrent find/insert on either map is a data race. erlav_init_nif is the
// only writer (registers a new schema) and takes a unique_lock; the
// encode/decode NIFs only ever read a schema pointer for a given id (via
// find(), never operator[] -- operator[] would insert a null entry for an
// unknown id, turning a lookup into a write) and take a shared_lock, so
// concurrent encode/decode calls run fully in parallel with each other and
// only block against the rare init-time write.
static std::shared_mutex erlav_schema_mutex;

// Looks up a previously-registered schema by id without ever mutating the
// map (unlike erlav_encoders_map[enc_ref], which inserts a null entry for an
// unknown id). Returns nullptr if enc_ref is not a valid schema id -- callers
// must check before dereferencing.
mkh_avro2::SchemaItem*
find_schema(int enc_ref) {
    std::shared_lock<std::shared_mutex> lock(erlav_schema_mutex);
    auto it = erlav_encoders_map.find(enc_ref);
    return it == erlav_encoders_map.end() ? nullptr : it->second;
}

// True when the current call already runs on a dirty CPU scheduler, i.e. it
// is the rescheduled half of an enif_schedule_nif hand-off (#130).
static inline bool
on_dirty_cpu_scheduler() {
    return enif_thread_type() == ERL_NIF_THR_DIRTY_CPU_SCHEDULER;
}

// Builds the {error, Msg, Code} tuple shared by every failure path in this
// file -- erlav_init_nif and erlav_encode_nif both need the exact same
// shape, so callers on the Erlang side can branch on one consistent
// contract ({error, _, _} means failure) instead of each NIF having its own
// ad hoc error representation.
ERL_NIF_TERM
make_error_tuple(ErlNifEnv* env, const std::string& msg, int code) {
    ERL_NIF_TERM t1 = enif_make_atom(env, "error");
    ERL_NIF_TERM t2 = enif_make_string(env, msg.c_str(), ERL_NIF_LATIN1);
    ERL_NIF_TERM t3 = enif_make_int(env, code);
    return enif_make_tuple3(env, t1, t2, t3);
}

// Shared body for erlav_init/1 and erlav_init/2.
ERL_NIF_TERM
erlav_init_impl(ErlNifEnv* env, ERL_NIF_TERM filename_term, bool use_negative_block_count, bool decode_sub_binaries, size_t encoder_binary_capacity,
                size_t dirty_decode_min_bytes = SIZE_MAX, bool dirty_encode = false) {
    ErlNifBinary sbin;
    std::string filename;
    int ret;

    if (!enif_inspect_binary(env, filename_term, &sbin)) {
        // Previously returned the bare integer 0 here, indistinguishable
        // from "handle 0" by any caller that only checks "is it a bare
        // int" -- now returns the same {error, Msg, Code} shape as every
        // other failure below, so erlav_init/1 has one consistent success
        // (integer id >= 1) / failure ({error, _, _}) contract.
        return make_error_tuple(env, "erlav_init: argument is not a binary", 100);
    }
    filename.assign((const char*) sbin.data, sbin.size);
    auto key = std::make_tuple(filename, use_negative_block_count, decode_sub_binaries, encoder_binary_capacity,
                               dirty_decode_min_bytes, dirty_encode);

    std::unique_lock<std::shared_mutex> lock(erlav_schema_mutex);

    auto found = erlav_schema_map.find(key);
    if (found != erlav_schema_map.end()) {
        return enif_make_int(env, found->second);
    }

    // Schema parsing (read_schema -> mkh_avro2::read_schema -> json::parse
    // + resolve_user_types + the SchemaItem tree walk) was previously
    // completely unguarded here, unlike erlav_encode_nif's try/catch a few
    // lines down -- a malformed .avsc file (bad JSON, or one that fails the
    // hardcoded well-formed-schema assumptions in schema_item.hh, e.g. its
    // "Not implemented" branches) threw a raw C++ exception straight across
    // the NIF boundary. That's undefined behavior per the Erlang NIF API
    // (NIFs must not let a C++ exception escape into the calling BEAM
    // scheduler) and can crash the whole VM, not just fail this call.
    try {
        ret = static_cast<int>(erlav_schema_map.size()) + 1;
        auto* schema = mkh_avro2::read_schema(filename, use_negative_block_count, decode_sub_binaries);
        schema->encoder_binary_capacity = encoder_binary_capacity;
        schema->dirty_decode_min_bytes = dirty_decode_min_bytes;
        schema->dirty_encode = dirty_encode;
        // Only register the new id once parsing has fully succeeded --
        // registering `key` first and filling in erlav_encoders_map after
        // (the previous order) meant a throw here left erlav_schema_map
        // pointing at an id with no matching encoder, so every future
        // erlav_init/1 call for this same filename would keep returning
        // that broken id instead of retrying (e.g. after the .avsc file on
        // disk is fixed).
        erlav_schema_map[key] = ret;
        erlav_encoders_map[ret] = schema;
    } catch (nlohmann::json::exception const& je) {
        return make_error_tuple(env, std::string("erlav_init: ") + je.what(), 101);
    } catch (std::exception const& e) {
        // Covers schema_item.hh's throw std::runtime_error("Not implemented
        // ...") for schema constructs read_schema doesn't support, plus any
        // other standard-library exception the parse/build path might
        // raise.
        return make_error_tuple(env, std::string("erlav_init: ") + e.what(), 102);
    } catch (...) {
        return make_error_tuple(env, "erlav_init: unknown error", 103);
    }

    return enif_make_int(env, ret);
}

ERL_NIF_TERM
erlav_init_nif(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    return erlav_init_impl(env, argv[0], false, false, 0);
}

// erlav_init/2 -- argv[1] is an options list. `use_negative_block_count`
// registers the schema
// so encodearray/encodemap (mkh_avro2.hh) emit Avro's negative block-count
// form instead of the default plain positive count (see #15 -- this is the
// form erlavro's own encoder emits for essentially every array/map). The
// atom `decode_sub_binaries` makes erlav_decode_fast/2 return strings/bytes
// of 65+ bytes as sub-binaries of the input (see #74). The tuple
// {encoder_buffer, {binary, Capacity}} selects a request-owned binary buffer.
// {dirty_decode, MinBytes} and the atom `dirty_encode` move large decodes /
// all encodes to a dirty CPU scheduler (#130).
ERL_NIF_TERM
erlav_init_nif2(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    ERL_NIF_TERM list = argv[1];
    ERL_NIF_TERM head;
    bool use_negative_block_count = false;
    bool decode_sub_binaries = false;
    size_t encoder_binary_capacity = 0;
    bool seen_encoder_buffer = false;
    size_t dirty_decode_min_bytes = SIZE_MAX;
    bool seen_dirty_decode = false;
    bool dirty_encode = false;

    if (!enif_is_list(env, list)) {
        return enif_make_badarg(env);
    }
    while (enif_get_list_cell(env, list, &head, &list)) {
        char atom[32];
        int arity;
        const ERL_NIF_TERM* tuple;
        if (enif_get_tuple(env, head, &arity, &tuple) && arity > 0 &&
            enif_is_identical(tuple[0], enif_make_atom(env, "encoder_buffer"))) {
            const ERL_NIF_TERM* spec;
            int spec_arity;
            ErlNifUInt64 capacity;
            if (seen_encoder_buffer || arity != 2 ||
                !enif_get_tuple(env, tuple[1], &spec_arity, &spec) ||
                spec_arity != 2 ||
                !enif_is_identical(spec[0], enif_make_atom(env, "binary")) ||
                !enif_get_uint64(env, spec[1], &capacity) || capacity == 0 ||
                capacity > SIZE_MAX) {
                return enif_make_badarg(env);
            }
            encoder_binary_capacity = static_cast<size_t>(capacity);
            seen_encoder_buffer = true;
            continue;
        }
        if (enif_get_tuple(env, head, &arity, &tuple) && arity > 0 &&
            enif_is_identical(tuple[0], enif_make_atom(env, "dirty_decode"))) {
            ErlNifUInt64 min_bytes;
            // A size beyond SIZE_MAX could never be reached; SIZE_MAX itself
            // is the internal "off" value.
            if (seen_dirty_decode || arity != 2 ||
                !enif_get_uint64(env, tuple[1], &min_bytes) ||
                min_bytes >= SIZE_MAX) {
                return enif_make_badarg(env);
            }
            dirty_decode_min_bytes = static_cast<size_t>(min_bytes);
            seen_dirty_decode = true;
            continue;
        }
        if (enif_get_atom(env, head, atom, sizeof(atom), ERL_NIF_LATIN1) &&
            std::strcmp(atom, "use_negative_block_count") == 0) {
            use_negative_block_count = true;
        } else if (enif_get_atom(env, head, atom, sizeof(atom), ERL_NIF_LATIN1) &&
                   std::strcmp(atom, "decode_sub_binaries") == 0) {
            decode_sub_binaries = true;
        } else if (enif_get_atom(env, head, atom, sizeof(atom), ERL_NIF_LATIN1) &&
                   std::strcmp(atom, "dirty_encode") == 0) {
            dirty_encode = true;
        }
    }

    if (!enif_is_empty_list(env, list)) return enif_make_badarg(env);

    return erlav_init_impl(env, argv[0], use_negative_block_count, decode_sub_binaries, encoder_binary_capacity,
                           dirty_decode_min_bytes, dirty_encode);
}

ERL_NIF_TERM
erlav_encode_nif(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    int enc_ref = 0;

    if (!enif_get_int(env, argv[0], &enc_ref)) {
        return enif_make_badarg(env);
    }
    auto* schema = find_schema(enc_ref);
    if (schema == nullptr) {
        // Unknown schema id -- previously this fell through to encode()
        // with a null SchemaItem* (via erlav_encoders_map[enc_ref], which
        // silently inserts a null entry for a missing key) and crashed on
        // first dereference. Fail explicitly instead.
        return enif_make_badarg(env);
    }
    // `dirty_encode` (#130): run this call on a dirty CPU scheduler. The
    // same function is re-entered there with the same arguments.
    if (schema->dirty_encode && !on_dirty_cpu_scheduler()) {
        return enif_schedule_nif(env, "erlav_encode", ERL_NIF_DIRTY_JOB_CPU_BOUND,
                                 erlav_encode_nif, argc, argv);
    }
    try {
        auto ret = mkh_avro2::encode(env, schema, &argv[1]);
        return ret;
    } catch (int x) {
        return enif_make_int(env, x);
    } catch (mkh_avro::AvroException const& ae) {
        return make_error_tuple(env, ae.message, ae.code);
    } catch (std::out_of_range const& ofr) {
        return make_error_tuple(env, ofr.what(), 9990);
    } catch (...) {
        return make_error_tuple(env, "unknown error", 9991);
    }
    return enif_make_int(env, -1);
}

ERL_NIF_TERM
erlav_decode_nif(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    ErlNifBinary sbin;
    ERL_NIF_TERM ret_map = enif_make_new_map(env);
    int enc_ref = 0;

    if (!enif_get_int(env, argv[0], &enc_ref)) {
        return enif_make_badarg(env);
    }

    if (!enif_inspect_binary(env, argv[1], &sbin)) {
        return ret_map;
    }

    auto* schema = find_schema(enc_ref);
    if (schema == nullptr) {
        return enif_make_badarg(env);
    }

    std::vector<uint8_t> encdata(sbin.data, sbin.data + sbin.size);
    //std::cout << "encdata vector length: " <<  encdata.size() << "\r\n";
    std::vector<uint8_t>::iterator it = encdata.begin();

    try {
        ret_map = mkh_avro2::decode(env, schema, it, encdata.end());
    } catch (mkh_avro::AvroException const& ae) {
        ERL_NIF_TERM t1 = enif_make_atom(env, "error");
        ERL_NIF_TERM t2 =
            enif_make_string(env, &(ae.message[0]), ERL_NIF_LATIN1);
        ERL_NIF_TERM t3 = enif_make_int(env, ae.code);
        return enif_make_tuple3(env, t1, t2, t3);
    } catch (std::out_of_range const& ofr) {
        ERL_NIF_TERM t1 = enif_make_atom(env, "error");
        std::string wstr = ofr.what();
        ERL_NIF_TERM t2 =
            enif_make_string(env, wstr.c_str(), ERL_NIF_LATIN1);
        ERL_NIF_TERM t3 = enif_make_int(env, 9990);
        return enif_make_tuple3(env, t1, t2, t3);
    } catch (...) {
        ERL_NIF_TERM t1 = enif_make_atom(env, "error");
        ERL_NIF_TERM t2 =
            enif_make_string(env, "unknown error", ERL_NIF_LATIN1);
        ERL_NIF_TERM t3 = enif_make_int(env, 9991);
        return enif_make_tuple3(env, t1, t2, t3);
    }

    //std::cout << "decode done\r\n";
/*
    int64_t ret1 = mkh_avro2::decodeLong(it);
    std::cout << "value: " <<  ret1 << "\r\n";
    int64_t ret2 = mkh_avro2::decodeLong(it);
    std::cout << "value: " <<  ret2 << "\r\n";
    int64_t ret3 = mkh_avro2::decodeLong(it);
    std::cout << "value: " <<  ret3 << "\r\n";
    int64_t ret4 = mkh_avro2::decodeLong(it);
    std::cout << "value: " <<  ret4 << "\r\n";
    int64_t ret5 = mkh_avro2::decodeLong(it);
    std::cout << "value: " <<  ret5 << "\r\n";
    int64_t ret6 = mkh_avro2::decodeLong(it);
    std::cout << "value: " <<  ret6 << "\r\n";
*/

    return ret_map;
}

ERL_NIF_TERM
erlav_decode_nif_fast(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    ErlNifBinary sbin;
    ERL_NIF_TERM ret_map = enif_make_new_map(env);
    int enc_ref = 0;

    if (!enif_get_int(env, argv[0], &enc_ref)) {
        return enif_make_badarg(env);
    }

    if (!enif_inspect_binary(env, argv[1], &sbin)) {
        return ret_map;
    }

    auto* schema = find_schema(enc_ref);
    if (schema == nullptr) {
        return enif_make_badarg(env);
    }

    // `{dirty_decode, MinBytes}` (#130): large inputs move to a dirty CPU
    // scheduler. The same function is re-entered there with the same
    // arguments and skips this check.
    if (sbin.size >= schema->dirty_decode_min_bytes && !on_dirty_cpu_scheduler()) {
        return enif_schedule_nif(env, "erlav_decode_fast", ERL_NIF_DIRTY_JOB_CPU_BOUND,
                                 erlav_decode_nif_fast, argc, argv);
    }

    uint8_t* p = sbin.data;

    mkh_avro2::reset_decode_budget();
    const mkh_avro2::DecodeCtx ctx{sbin.data + sbin.size, sbin.data, argv[1],
                                   schema->decode_sub_binaries};
    try {
        ret_map = mkh_avro2::decode(env, schema, p, ctx);
    } catch (mkh_avro::AvroException const& ae) {
        ERL_NIF_TERM t1 = enif_make_atom(env, "error");
        ERL_NIF_TERM t2 =
            enif_make_string(env, &(ae.message[0]), ERL_NIF_LATIN1);
        ERL_NIF_TERM t3 = enif_make_int(env, ae.code);
        return enif_make_tuple3(env, t1, t2, t3);
    } catch (std::out_of_range const& ofr) {
        ERL_NIF_TERM t1 = enif_make_atom(env, "error");
        std::string wstr = ofr.what();
        ERL_NIF_TERM t2 =
            enif_make_string(env, wstr.c_str(), ERL_NIF_LATIN1);
        ERL_NIF_TERM t3 = enif_make_int(env, 9990);
        return enif_make_tuple3(env, t1, t2, t3);
    } catch (...) {
        ERL_NIF_TERM t1 = enif_make_atom(env, "error");
        ERL_NIF_TERM t2 =
            enif_make_string(env, "unknown error", ERL_NIF_LATIN1);
        ERL_NIF_TERM t3 = enif_make_int(env, 9991);
        return enif_make_tuple3(env, t1, t2, t3);
    }

    return ret_map;
}

// ---------------------------------------------------------------- projections
//
// Partial decode (#53, docs/design-partial-decode.md): erlav_projection/2
// compiles a field spec against a registered schema once; erlav_decode_projected/2
// then decodes only those fields. Projections live in their own id space,
// guarded by the same mutex as the schema maps (rare write, shared reads). A
// Projection holds a SchemaItem* that is never freed (schemas are never
// unregistered), and is immutable once registered.
struct ProjectionEntry {
    mkh_avro2::SchemaItem* schema;
    mkh_avro2::Projection* projection;
};
static std::map<int, ProjectionEntry> erlav_projections_map;
// (schema id, canonical resolved selection) -> projection id, so the same
// spec compiled twice returns the same id instead of growing the registry.
static std::map<std::pair<int, std::string>, int> erlav_projection_ids;

ERL_NIF_TERM
erlav_projection_nif(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    int schema_id = 0;
    if (!enif_get_int(env, argv[0], &schema_id)) {
        return enif_make_badarg(env);
    }
    auto* schema = find_schema(schema_id);
    if (schema == nullptr) {
        return enif_make_badarg(env);
    }

    // Compile outside the lock: it only reads the (immutable) schema tree.
    std::unique_ptr<mkh_avro2::Projection> proj;
    try {
        proj.reset(mkh_avro2::compile_projection(env, schema, argv[1]));
    } catch (mkh_avro::AvroException const& ae) {
        return make_error_tuple(env, ae.message, ae.code);
    } catch (...) {
        return make_error_tuple(env, "erlav_projection: unknown error", 9991);
    }

    auto key = std::make_pair(schema_id, mkh_avro2::projection_canonical_form(*proj));
    std::unique_lock<std::shared_mutex> lock(erlav_schema_mutex);
    auto found = erlav_projection_ids.find(key);
    int id;
    if (found != erlav_projection_ids.end()) {
        id = found->second;
    } else {
        try {
            id = static_cast<int>(erlav_projections_map.size()) + 1;
            erlav_projections_map.emplace(id, ProjectionEntry{schema, proj.get()});
            try {
                erlav_projection_ids.emplace(std::move(key), id);
            } catch (...) {
                erlav_projections_map.erase(id);
                throw;
            }
            proj.release(); // now owned by the registry
        } catch (...) {
            return make_error_tuple(env, "erlav_projection: out of memory", 9991);
        }
    }
    return enif_make_tuple2(env, enif_make_atom(env, "ok"), enif_make_int(env, id));
}

ERL_NIF_TERM
erlav_decode_projected_nif(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    int proj_id = 0;
    ErlNifBinary sbin;

    if (!enif_get_int(env, argv[0], &proj_id) || !enif_inspect_binary(env, argv[1], &sbin)) {
        return enif_make_badarg(env);
    }

    ProjectionEntry entry;
    {
        std::shared_lock<std::shared_mutex> lock(erlav_schema_mutex);
        auto it = erlav_projections_map.find(proj_id);
        if (it == erlav_projections_map.end()) {
            return enif_make_badarg(env);
        }
        entry = it->second;
    }

    // Same `{dirty_decode, MinBytes}` rule as erlav_decode_fast (#130).
    if (sbin.size >= entry.schema->dirty_decode_min_bytes && !on_dirty_cpu_scheduler()) {
        return enif_schedule_nif(env, "erlav_decode_projected", ERL_NIF_DIRTY_JOB_CPU_BOUND,
                                 erlav_decode_projected_nif, argc, argv);
    }

    uint8_t* p = sbin.data;
    mkh_avro2::reset_decode_budget();
    // Strings are always copied, even for a schema initialised with
    // decode_sub_binaries: a projection typically keeps a few fields out of a
    // large message, and a sub-binary would pin the whole input for them.
    const mkh_avro2::DecodeCtx ctx{sbin.data + sbin.size, sbin.data, argv[1], false};
    try {
        return mkh_avro2::project(env, entry.schema, entry.projection, p, ctx);
    } catch (mkh_avro::AvroException const& ae) {
        return make_error_tuple(env, ae.message, ae.code);
    } catch (std::out_of_range const& ofr) {
        return make_error_tuple(env, ofr.what(), 9990);
    } catch (...) {
        return make_error_tuple(env, "unknown error", 9991);
    }
}

ERL_NIF_TERM
int_encode_nif(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    ErlNifBinary retbin;
    std::vector<uint8_t> retv;
    unsigned int len;
    long i64;
    ERL_NIF_TERM elem, list;
    retv.reserve(100);

    list = argv[0];
    if (!enif_is_list(env, list)) {
        return enif_make_badarg(env);
    }
    enif_get_list_length(env, list, &len);
    for (uint32_t i = 0; i < len; i++) {
        if (enif_get_list_cell(env, list, &elem, &list)) {
            enif_get_int64(env, elem, &i64);
            mkh_avro2::encodeVarint(i64, retv);
        }
    }


    auto retlen = retv.size();
    enif_alloc_binary(retlen, &retbin);
    memcpy(retbin.data, retv.data(), retlen);
    return enif_make_binary(env, &retbin);
}

ERL_NIF_TERM
int_decode_nif(ErlNifEnv* env, int argc, const ERL_NIF_TERM argv[]) {
    ErlNifBinary sbin;
    std::vector<ERL_NIF_TERM> retv;

    if (!enif_inspect_binary(env, argv[0], &sbin)) {
        return enif_make_badarg(env);
    }
    uint8_t* p = sbin.data;
    uint8_t* end = sbin.data + sbin.size;
    try {
        while ( p < end ){
            uint64_t ri = mkh_avro2::decodeVarint(p, end);
            retv.push_back(enif_make_int64(env, ri));
        }
    } catch (...) {
        // Truncated or over-long varint: a C++ exception must not escape a NIF.
        return enif_make_badarg(env);
    }

    return enif_make_list_from_array(env, retv.data(), retv.size());
}

ErlNifFunc nif_funcs[] = {{"erlav_init", 1, erlav_init_nif},
                          {"erlav_init", 2, erlav_init_nif2},
                          {"erlav_encode", 2, erlav_encode_nif},
                          {"erlav_decode_fast", 2, erlav_decode_nif_fast},
                          {"erlav_projection", 2, erlav_projection_nif},
                          {"erlav_decode_projected", 2, erlav_decode_projected_nif},
                          {"int_encode", 1, int_encode_nif},
                          {"int_decode", 1, int_decode_nif},
                          {"erlav_decode", 2, erlav_decode_nif}};

ERL_NIF_INIT(erlav_nif, nif_funcs, nullptr, nullptr, nullptr, nullptr);
