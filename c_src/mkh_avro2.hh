#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <vector>

#include "avro_exceptions.hh"
#include "include/json.hpp"
#include "mkh_avro_decoder.hh"
#include "stack_or_heap_buffer.hh"

#ifndef SI_H
#define SI_H
#include "schema_item.hh"
#endif

using json = nlohmann::json;

namespace mkh_avro2 {


// A request-owned buffer. Once transferred to BEAM it cannot be reused:
// the returned sub-binary may outlive the encoding call.
class BinaryEncodeBuffer {
    ErlNifBinary bin_{};
    size_t size_ = 0;
    size_t initial_capacity_;
    bool owned_ = false;

    void reserve(size_t required) {
        if (owned_ && required <= bin_.size) return;
        size_t capacity = owned_ ? bin_.size : initial_capacity_;
        while (capacity < required) {
            if (capacity > SIZE_MAX / 2) { capacity = required; break; }
            capacity *= 2;
        }
        if (!(owned_ ? enif_realloc_binary(&bin_, capacity)
                     : enif_alloc_binary(capacity, &bin_))) {
            throw std::bad_alloc();
        }
        owned_ = true;
    }
public:
    explicit BinaryEncodeBuffer(size_t initial_capacity = 256)
        : initial_capacity_(initial_capacity) {}
    BinaryEncodeBuffer(const BinaryEncodeBuffer&) = delete;
    BinaryEncodeBuffer& operator=(const BinaryEncodeBuffer&) = delete;
    ~BinaryEncodeBuffer() { if (owned_) enif_release_binary(&bin_); }
    size_t size() const { return size_; }
    uint8_t* data() { return bin_.data; }
    uint8_t* begin() { return bin_.data; }
    uint8_t* end() { return size_ ? bin_.data + size_ : bin_.data; }
    uint8_t& at(size_t index) { return bin_.data[index]; }
    void resize(size_t size) { if (size > size_) reserve(size); size_ = size; }
    void push_back(uint8_t value) {
        if (size_ == SIZE_MAX) throw std::bad_alloc();
        reserve(size_ + 1);
        bin_.data[size_++] = value;
    }
    template <typename It> void insert(uint8_t*, It first, It last) {
        if (first == last) return;
        size_t count = static_cast<size_t>(last - first);
        if (count > SIZE_MAX - size_) throw std::bad_alloc();
        reserve(size_ + count);
        memcpy(bin_.data + size_, &*first, count);
        size_ += count;
    }
    ERL_NIF_TERM finish(ErlNifEnv* env) {
        reserve(size_);
        ERL_NIF_TERM binary = enif_make_binary(env, &bin_);
        owned_ = false;
        return enif_make_sub_binary(env, binary, 0, size_);
    }
};

extern const std::vector<std::string> scalars;

SchemaItem* read_schema(std::string, bool use_negative_block_count = false, bool decode_sub_binaries = false);
ERL_NIF_TERM encode(ErlNifEnv*, SchemaItem*, const ERL_NIF_TERM*);
template <typename Buffer>
int encodevalue(SchemaItem*, ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encodescalar(int, ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encodeunion(SchemaItem*, ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encodearray(SchemaItem*, ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encoderecord(SchemaItem* si,
                 ErlNifEnv*,
                 const ERL_NIF_TERM*,
                 Buffer*);
template <typename Buffer>
int encodemap(SchemaItem* si, ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encode_int(ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encode_int(ErlNifEnv*, int, Buffer*);
template <typename Buffer>
int encode_long(ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encode_long_fast(ErlNifEnv*, int64_t, Buffer*);
template <typename Buffer>
int encode_float(ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encode_double(ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encode_string(ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encode_bytes(ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
template <typename Buffer>
int encode_boolean(ErlNifEnv*, ERL_NIF_TERM*, Buffer*);
int enif_get_bool(ErlNifEnv*, ERL_NIF_TERM*, bool*);
template <typename Buffer>
int encodeenum(SchemaItem* si,
               ErlNifEnv*,
               ERL_NIF_TERM*,
               Buffer*);
template <typename Buffer>
int encode_fixed(SchemaItem* si,
                  ErlNifEnv*,
                  ERL_NIF_TERM*,
                  Buffer*);
size_t encodeInt32(int32_t, std::array<uint8_t, 5>& output) noexcept;
size_t encodeVarint(int64_t, std::vector<uint8_t>&) noexcept;
size_t encodeInt64Raw(int64_t, uint8_t* output) noexcept;
size_t encodeInt32Raw(int32_t, uint8_t* output) noexcept;

ERL_NIF_TERM
encode(ErlNifEnv* env, SchemaItem* si, const ERL_NIF_TERM* input) {
    if (!enif_is_map(env, *input)) {
        return enif_make_badarg(env);
    }
    if (si->encoder_binary_capacity != 0) {
        BinaryEncodeBuffer retv(si->encoder_binary_capacity);
        encoderecord(si, env, input, &retv);
        return retv.finish(env);
    }

    // Reuse the vector per scheduler, and copy it into a fresh BEAM binary.
    thread_local std::vector<uint8_t> retv;
    retv.clear();
    if (retv.capacity() == 0) retv.reserve(10000);
    encoderecord(si, env, input, &retv);
    ErlNifBinary retbin;
    if (!enif_alloc_binary(retv.size(), &retbin)) throw std::bad_alloc();
    if (!retv.empty()) memcpy(retbin.data, retv.data(), retv.size());
    return enif_make_binary(env, &retbin);

}

// A record field declared with the bare type "null" (not as a union member).
// Avro's null has exactly one value and no bytes on the wire; erlav spells it
// `undefined`, which is also what a nullable union decodes to. Anything else
// is a type mismatch and keeps returning 1, the code this case always
// returned (it fell out of encodescalar's switch), so only the one legal
// value changes behaviour (#45).
static inline int
encode_null_field(ErlNifEnv* env, ERL_NIF_TERM* val) {
    char atom[16];
    if (enif_get_atom(env, *val, atom, sizeof(atom), ERL_NIF_LATIN1) &&
        std::strcmp(atom, "undefined") == 0) {
        return 0;
    }
    return 1;
}

template <typename Buffer>
int
encodevalue(SchemaItem* si,
            ErlNifEnv* env,
            ERL_NIF_TERM* val,
            Buffer* ret) {
    switch (si->obj_type) {
        case 0:
            // "null" is not in the scalars table, so a bare-null field has
            // scalar_type == -1 and obj_field == "null". The scalar_type test
            // comes first so the string compare never runs for real scalars.
            if (si->scalar_type < 0 && si->obj_field == "null") {
                return encode_null_field(env, val);
            }
            return encodescalar(si->scalar_type, env, val, ret);
        case 1:
            return encodeunion(si, env, val, ret);
        case 2:
            return encodearray(si, env, val, ret);
        case 3:
            return encoderecord(si, env, val, ret);
        case 4:
            return encodemap(si, env, val, ret);
        case 5:
            return encodeenum(si, env, val, ret);
        case 6:
            return encode_fixed(si, env, val, ret);
        default:
            mkh_avro::throw_unknown_obj_type("encodevalue", si->obj_type);
    }
}

template <typename Buffer>
int
encodeenum(SchemaItem* si,
           ErlNifEnv* env,
           ERL_NIF_TERM* input,
           Buffer* ret) {
    ErlNifBinary sbin;
    std::string enumval;

    if (!enif_inspect_binary(env, *input, &sbin)) {
        return 11;
    }

    enumval.assign((const char*) sbin.data, sbin.size);
    try {
        auto ind = si->array_multi_type.at(enumval);
        return encode_int(env, ind, ret);
    } catch (const std::out_of_range& oor) {
        throw mkh_avro::AvroException(
            "Rec:" + si->obj_name + " enum bad value:" + enumval, 11);
    }
}

// Avro "fixed" -- exactly si->fixed_size bytes, written as-is with no
// length prefix (unlike bytes/string, whose length is wire-encoded from
// the data). See #39.
template <typename Buffer>
int
encode_fixed(SchemaItem* si,
             ErlNifEnv* env,
             ERL_NIF_TERM* input,
             Buffer* ret) {
    ErlNifBinary sbin;

    if (!enif_inspect_binary(env, *input, &sbin)) {
        return 12;
    }
    if (static_cast<int>(sbin.size) != si->fixed_size) {
        throw mkh_avro::AvroException(
            "Rec:" + si->obj_name + " fixed size mismatch: expected " +
                std::to_string(si->fixed_size) + " got " +
                std::to_string(sbin.size),
            12);
    }

    auto offset = ret->size();
    ret->resize(offset + sbin.size);
    memcpy(ret->data() + offset, sbin.data, sbin.size);
    return 0;
}

template <typename Buffer>
int
encodemap(SchemaItem* si,
          ErlNifEnv* env,
          ERL_NIF_TERM* input,
          Buffer* ret) {
    ErlNifMapIterator iter;
    ERL_NIF_TERM key;
    ERL_NIF_TERM val;
    ErlNifBinary sbin;
    size_t map_size;

    if (!enif_is_map(env, *input)) {
        return 10;
    }

    if (!enif_get_map_size(env, *input, &map_size)) {
        return 10;
    }

    if (!enif_map_iterator_create(
            env, *input, &iter, ERL_NIF_MAP_ITERATOR_HEAD)) {
        return 10;
    }

    // Negative block-count form (see #15/schema_item.hh) needs the block's
    // encoded byte length written *before* the block header, so entries are
    // encoded into a scratch buffer first and the real header (negative
    // count + byte length) is prefixed onto `ret` afterwards. Only entered
    // when there's at least one entry -- an empty map is still just a
    // single 0 byte in both forms.
    bool negative = si->use_negative_block_count && map_size > 0;
    Buffer block_buf;
    Buffer* target = ret;
    if (negative) {
        target = &block_buf;
    } else {
        encode_long_fast(env, static_cast<int64_t>(map_size), ret);
    }

    if (si->values_are_union) {
        // Map values are a union (e.g. {"values": ["null", "string"]}) --
        // every value needs the per-entry union type-index byte that
        // encodeunion already knows how to write (it reads si->is_nullable/
        // si->childItems directly, which read_internal_types populated on
        // this very SchemaItem the same way it would for a nullable/union
        // record field). Checked before obj_field, since values_are_union
        // can be true alongside either has_child_items (a non-null
        // complex union member) or a scalar obj_field (the union's
        // non-null scalar member) -- neither of the two branches below
        // knows to write the discriminator byte. See #32.
        do {
            if (!enif_map_iterator_get_pair(env, &iter, &key, &val)) {
                continue;
            }
            if (!enif_inspect_binary(env, key, &sbin)) {
                // Non-binary key: already counted in the block header, so
                // skipping it would corrupt the stream. See #102.
                enif_map_iterator_destroy(env, &iter);
                return 10;
            }
            encode_long_fast(env, static_cast<int64_t>(sbin.size), target);
            target->insert(target->end(), sbin.data, sbin.data + sbin.size);
            if (encodeunion(si, env, &val, target) != 0) {
                return 8;
            }
        } while (enif_map_iterator_next(env, &iter));
    } else if (!si->has_child_items) { // map of scalar types
        // scalar_type is precomputed at schema-parse time and kept in
        // lockstep with obj_field (see schema_item.hh) -- read it directly
        // instead of re-scanning the scalars table on every map encode.
        auto st = si->scalar_type;
        if (st == 0 || st == 1) {
            // Fast path for map<int>/map<long>: batch each entry's
            // key-length varint + key bytes + value varint into one
            // on-stack scratch buffer, then append with a single
            // vector::insert -- instead of three separate inserts per
            // entry (key length varint, key bytes, value varint via
            // encode_int/long), each independently rechecking capacity and
            // potentially triggering a memmove. See #18, mirroring the
            // array<int>/array<long> fix in #16/#17.
            //
            // Unlike encodearray's whole-array batch, this batches only
            // one entry at a time: map keys are variable-length strings
            // interleaved with values, so sizing a single scratch buffer
            // for the *whole* map up front would need an extra full pass
            // over every key's length first -- the same two-pass
            // bookkeeping that made the array<string> attempt ~15%
            // *slower* (see
            // docs/array-string-encoding-optimization-attempt.md).
            // Per-entry batching needs no extra pass: the key's size is
            // already known from the iterator, and only fixed-size
            // varints are being batched alongside it.
            StackOrHeapBuffer<uint8_t, 256> entry_buf;
            const size_t max_val_bytes = (st == 1) ? 10 : 5;
            do {
                if (!enif_map_iterator_get_pair(env, &iter, &key, &val)) {
                    continue;
                }
                if (!enif_inspect_binary(env, key, &sbin)) {
                    // Non-binary key: already counted in the block header, so
                    // skipping it would corrupt the stream. See #102.
                    enif_map_iterator_destroy(env, &iter);
                    return 10;
                }
                long i64 = 0;
                int32_t i32 = 0;
                if (st == 1) {
                    if (!enif_get_int64(env, val, &i64)) {
                        return 8; // encode scalar failed
                    }
                } else {
                    if (!enif_get_int(env, val, &i32)) {
                        return 8; // encode scalar failed
                    }
                }
                // Worst case: 10-byte key-length varint + key bytes +
                // up to 10-byte value varint.
                size_t needed = 10 + sbin.size + max_val_bytes;
                uint8_t* entry = entry_buf.acquire(needed);
                uint8_t* out = entry;
                out += encodeInt64Raw(static_cast<int64_t>(sbin.size), out);
                memcpy(out, sbin.data, sbin.size);
                out += sbin.size;
                if (st == 1) {
                    out += encodeInt64Raw(i64, out);
                } else {
                    out += encodeInt32Raw(i32, out);
                }
                target->insert(target->end(), entry, out);
            } while (enif_map_iterator_next(env, &iter));
        } else {
            do {
                if (!enif_map_iterator_get_pair(env, &iter, &key, &val)) {
                    continue;
                }
                if (!enif_inspect_binary(env, key, &sbin)) {
                    // Non-binary key: already counted in the block header, so
                    // skipping it would corrupt the stream. See #102.
                    enif_map_iterator_destroy(env, &iter);
                    return 10;
                }
                // encode key: length-prefixed string
                encode_long_fast(env, static_cast<int64_t>(sbin.size), target);
                target->insert(target->end(), sbin.data, sbin.data + sbin.size);
                // encode value
                encodescalar(st, env, &val, target);
            } while (enif_map_iterator_next(env, &iter));
        }
    } else { // map of complex types
        do {
            if (!enif_map_iterator_get_pair(env, &iter, &key, &val)) {
                continue;
            }
            if (!enif_inspect_binary(env, key, &sbin)) {
                // Non-binary key: already counted in the block header, so
                // skipping it would corrupt the stream. See #102.
                enif_map_iterator_destroy(env, &iter);
                return 10;
            }
            // encode key: length-prefixed string
            encode_long_fast(env, static_cast<int64_t>(sbin.size), target);
            target->insert(target->end(), sbin.data, sbin.data + sbin.size);
            // encode value
            encodevalue(si->childItems[0], env, &val, target);
        } while (enif_map_iterator_next(env, &iter));
    }

    enif_map_iterator_destroy(env, &iter);

    if (negative) {
        encode_long_fast(env, -static_cast<int64_t>(map_size), ret);
        encode_long_fast(env, static_cast<int64_t>(block_buf.size()), ret);
        ret->insert(ret->end(), block_buf.begin(), block_buf.end());
    }
    if (map_size > 0) {
        ret->push_back(0);
    }
    return 0;
}

// Below this many fields, per-field enif_get_map_value lookups (each an
// independent scan of the input map) are cheaper in practice than the
// single-pass iterator + hash-lookup strategy below: benchmarking against
// synthetic records of increasing width showed a crossover between 3 and 4
// fields (2-3 fields: single-pass ~10% *slower*; 4+ fields: single-pass
// increasingly faster, e.g. ~31% faster at 8 fields, ~52% at 20, ~23% on
// opnrtb.avsc's real ~430-field nested schema -- see #20). The single-pass
// approach's fixed cost (iterator setup, the found/present scratch arrays)
// isn't amortized until there are enough fields for the O(map_size) scan to
// beat O(nfields) independent O(map_size) scans. Tables 2/3/4/8/20 fields
// measured directly; this threshold sits just above the observed crossover.
static constexpr size_t SMALL_RECORD_FIELD_THRESHOLD = 3;

// Shared by both encoderecord() paths below (small-record and single-pass):
// given a field's value/presence, either encode it or fall back to the
// Avro default-handling rules for a missing field. Kept out of the two
// branches so default-handling semantics (union/array/enum defaults,
// schema-evolution defaults, ...) only need to change in one place -- see
// #26. static inline with a trivial body, so this is expected to disappear
// after inlining; it does not touch the small-record path's dominant cost
// (the enif_get_map_value calls themselves).
template <typename Buffer>
static inline void
encode_field_or_default(SchemaItem* it,
                         ERL_NIF_TERM* val,
                         bool found,
                         ErlNifEnv* env,
                         Buffer* ret,
                         const std::string& rec_name) {
    if (found) {
        int encodeCode = encodevalue(it, env, val, ret);
        if (encodeCode != 0) {
            throw mkh_avro::AvroException(
                "Rec:" + rec_name + " field:" + it->obj_name, encodeCode);
        }
    } else if (it->is_nullable == 1) {
        // A missing nullable field is null, at whatever index the schema gave
        // it (#69): zigzag(null_index) = null_index * 2, one byte for any
        // union with fewer than 64 members. It was a literal 0, correct only
        // when null is the first member -- the common case, kept as a plain
        // push_back with no arithmetic. Larger unions take the general path.
        if (it->null_index < 64) {
            ret->push_back(static_cast<uint8_t>(it->null_index << 1));
        } else {
            std::array<uint8_t, 5> output;
            const size_t len = encodeInt32(it->null_index, output);
            ret->insert(ret->end(), output.data(), output.data() + len);
        }
    } else if (it->obj_type == 2) {
        ret->push_back(0);
    }
}

// Places `key` by walking si->fields_in_term_order from `cursor`, instead of
// hashing it (#122). Small maps iterate keys in term order, so for a map
// holding the record's fields the next key is usually the field at the
// cursor. Fields that sort before the key are missing from the map (keys only
// increase) and the cursor moves past them for good. Returns SIZE_MAX when
// the key sorts before the cursor field or after every remaining one -- an
// extra key, or a map whose keys do not come in term order (a large
// hashmap) -- and the caller falls back to the hash lookup. A field the walk
// stepped over is still found by that lookup, so correctness never depends
// on iteration order; order only decides how often the walk hits.
static inline size_t
match_sorted_field(const SchemaItem* si, const ErlNifBinary& key, size_t& cursor) {
    const auto& order = si->fields_in_term_order;
    while (cursor < order.size()) {
        const std::string& name = si->childItems[order[cursor]]->obj_name;
        const size_t n = std::min(name.size(), key.size);
        int cmp = memcmp(key.data, name.data(), n);
        if (cmp == 0 && key.size != name.size()) {
            cmp = key.size < name.size() ? -1 : 1;
        }
        if (cmp == 0) {
            return order[cursor++];
        }
        if (cmp < 0) {
            return SIZE_MAX;
        }
        cursor++;
    }
    return SIZE_MAX;
}

template <typename Buffer>
int
encoderecord(SchemaItem* si,
             ErlNifEnv* env,
             const ERL_NIF_TERM* input,
             Buffer* ret) {
    if (!enif_is_map(env, *input)) {
        return 9;
    }

    auto nfields = si->childItems.size();

    if (nfields <= SMALL_RECORD_FIELD_THRESHOLD) {
        ERL_NIF_TERM val;
        const auto& keys = si->cached_keys;
        for (size_t i = 0; i < nfields; i++) {
            auto* it = si->childItems[i];
            bool found = enif_get_map_value(env, *input, keys[i], &val);
            encode_field_or_default(it, &val, found, env, ret, si->obj_name);
        }
        return 0;
    }

    // Single pass over the *input* map instead of nfields separate
    // enif_get_map_value calls (each of which independently re-scans the
    // whole map -- Erlang's small-map ("flatmap") representation does a
    // linear, binary-comparing scan per lookup, not a hash lookup).
    // Profiling a deeply-nested real-world schema showed this map-key-
    // lookup pattern dominating encoderecord's cost (~60% of total time,
    // see #20). field_index_by_name (built once at schema-init time
    // alongside cached_keys, see schema_item.hh) gives an O(1) "is this
    // input key one of my fields" check per map entry, so the whole
    // function becomes one O(map_size) walk instead of
    // O(nfields * map_size).
    // Plain uint8_t, not bool/std::vector<bool> -- avoids the latter's
    // bit-packed specialization (no contiguous pointer via .data()) while
    // still being usable directly as a boolean flag below.
    StackOrHeapBuffer<ERL_NIF_TERM, 64> found_buf;
    StackOrHeapBuffer<uint8_t, 64> present_buf;
    ERL_NIF_TERM* found = found_buf.acquire(nfields);
    uint8_t* present = present_buf.acquire(nfields);
    std::fill(present, present + nfields, 0);

    ErlNifMapIterator iter;
    ERL_NIF_TERM key, val;
    ErlNifBinary key_bin;
    // Position in si->fields_in_term_order of the next field the sorted walk
    // expects (#122).
    size_t cursor = 0;
    if (enif_map_iterator_create(
            env, *input, &iter, ERL_NIF_MAP_ITERATOR_HEAD)) {
        do {
            if (!enif_map_iterator_get_pair(env, &iter, &key, &val)) {
                continue;
            }
            if (!enif_inspect_binary(env, key, &key_bin)) {
                continue;
            }
            size_t idx = match_sorted_field(si, key_bin, cursor);
            if (idx == SIZE_MAX) {
                idx = si->find_field_index(
                    reinterpret_cast<const char*>(key_bin.data), key_bin.size);
            }
            if (idx != SIZE_MAX) {
                found[idx] = val;
                present[idx] = 1;
            }
        } while (enif_map_iterator_next(env, &iter));
        enif_map_iterator_destroy(env, &iter);
    }

    for (size_t i = 0; i < nfields; i++) {
        auto* it = si->childItems[i];
        encode_field_or_default(
            it, &found[i], present[i] != 0, env, ret, si->obj_name);
    }
    return 0;
}

template <typename Buffer>
int
encodearray(SchemaItem* si,
            ErlNifEnv* env,
            ERL_NIF_TERM* val,
            Buffer* ret) {
    ERL_NIF_TERM elem;
    if (enif_is_list(env, *val)) {
        // Single-pass list traversal: collect element handles into a
        // stack-local buffer (covers arrays up to 384 elements without
        // any heap allocation) with vector fallback for longer lists.
        // This eliminates the redundant O(n) walk that
        // enif_get_list_length triggers via erts_list_length.
        //
        // 384 was picked from real production traffic (OpenRTB bid
        // requests): fields like unified_ids/applist_ids/tvidlist_ids
        // (array<long>) regularly exceed 256 elements -- unified_ids alone
        // crossed 256 in ~10% of sampled encodes, with observed lengths up
        // to 341 -- so the previous cap pushed a routine fraction of real
        // arrays onto the heap fallback. 384 covers the observed p99/max
        // with headroom while staying a trivial stack cost (384 * 8 bytes =
        // 3KB per encodearray recursion level).
        StackOrHeapBuffer<ERL_NIF_TERM, 384> elem_buf;
        while (enif_get_list_cell(env, *val, &elem, val)) {
            elem_buf.push_back(elem);
        }
        const size_t len = elem_buf.size();
        ERL_NIF_TERM* elems = elem_buf.data();
        // Negative block-count form (see #15/schema_item.hh) needs the
        // block's encoded byte length written *before* the block header, so
        // elements are encoded into a scratch buffer first and the real
        // header (negative count + byte length) is prefixed onto `ret`
        // afterwards. Only entered when there's at least one element -- an
        // empty array is still just a single 0 byte in both forms.
        bool negative = si->use_negative_block_count && len > 0;
        Buffer block_buf;
        Buffer* target = ret;
        if (negative) {
            target = &block_buf;
        } else {
            encode_long_fast(env, static_cast<int64_t>(len), ret);
        }
        if (!si->has_child_items) {
            // scalar_type is precomputed at schema-parse time and kept in
            // lockstep with obj_field (see schema_item.hh) -- read it
            // directly instead of re-scanning the scalars table on every
            // array encode.
            auto st = si->scalar_type;
            if (st == 0 || st == 1) {
                // Fast path for array<int>/array<long>: encoding each
                // element via encodescalar()->encode_int/long() means a
                // separate vector::insert per element -- every call rechecks
                // capacity and can trigger a memmove. Profiling showed that
                // insert/memmove overhead (not the varint/zigzag math)
                // dominates this loop. Instead, write the whole run of
                // varints into a flat scratch buffer via raw pointer
                // (no per-element bounds checks), then append it to `ret`
                // in a single insert -- one capacity check, one potential
                // reallocation/memmove for the entire array.
                const size_t max_bytes = (st == 1) ? 10 : 5;
                // 3840 = 384 (element cap) * 10 (max varint bytes)
                StackOrHeapBuffer<uint8_t, 3840> scratch_buf;
                uint8_t* scratch = scratch_buf.acquire(len * max_bytes);
                uint8_t* out = scratch;
                if (st == 1) {
                    long i64;
                    for (size_t i = 0; i < len; i++) {
                        if (!enif_get_int64(env, elems[i], &i64)) {
                            return 8; // encode scalar failed
                        }
                        out += encodeInt64Raw(i64, out);
                    }
                } else {
                    int32_t i32;
                    for (size_t i = 0; i < len; i++) {
                        if (!enif_get_int(env, elems[i], &i32)) {
                            return 8; // encode scalar failed
                        }
                        out += encodeInt32Raw(i32, out);
                    }
                }
                target->insert(target->end(), scratch, out);
            } else {
                for (size_t i = 0; i < len; i++) {
                    if(encodescalar(st, env, &elems[i], target) > 0) {
                        return 8; // encode scalar failed
                    }
                }
            }
        } else if (si->has_child_items && si->array_type == 1) {
            for (size_t i = 0; i < len; i++) {
                elem = elems[i];
                if (enif_is_binary(env, elem)) {
                    // string or enum union member -- both carry a binary
                    // value on the Erlang side, so try string first
                    // (existing behavior) and fall back to enum.
                    bool encoded_ok = false;
                    if (si->array_multi_type.count("string")) {
                        int typeindex = si->array_multi_type.at("string");
                        auto saved_size = target->size();
                        encode_int(env, typeindex, target);
                        if (encode_string(env, &elems[i], target) == 0) {
                            encoded_ok = true;
                        } else {
                            target->resize(saved_size);
                        }
                    }
                    if (!encoded_ok && si->array_multi_type.count("enum")) {
                        int typeindex = si->array_multi_type.at("enum");
                        int child_idx =
                            si->array_multi_type_child_index.at("enum");
                        auto saved_size = target->size();
                        encode_int(env, typeindex, target);
                        try {
                            if (encodeenum(si->childItems[child_idx],
                                           env,
                                           &elems[i],
                                           target) == 0) {
                                encoded_ok = true;
                            } else {
                                target->resize(saved_size);
                            }
                        } catch (const mkh_avro::AvroException&) {
                            target->resize(saved_size);
                        }
                    }
                    if (!encoded_ok) {
                        return 8;
                    }
                } else if (enif_is_number(env, elem)) {
                    long i64;
                    double dbl;
                    if (enif_get_int64(env, elem, &i64)) {
                        // longs
                        try {
                            int typeindex = si->array_multi_type.at("long");
                            encode_int(env, typeindex, target);
                            encode_long(env, &elems[i], target);
                        } catch (...){
                            return 8;
                        }
                    } else if (enif_get_double(env, elem, &dbl)) {
                        try {
                            int typeindex = si->array_multi_type.at("double");
                            encode_int(env, typeindex, target);
                            encode_double(env, &elems[i], target);
                        } catch (...){
                            return 8;
                        }
                    } else {
                        return 8;
                    }
                } else if (enif_is_list(env, elem)) {
                    int typeindex = si->array_multi_type.at("array");
                    int child_idx = si->array_multi_type_child_index.at("array");
                    encode_int(env, typeindex, target);
                    encodearray(si->childItems[child_idx], env, &elems[i], target);
                } else if (enif_is_map(env, elem)) {
                    // record or map union member
                    bool encoded_ok = false;
                    for (const auto& ttype : {"record", "map"}) {
                        if (!si->array_multi_type.count(ttype)) {
                            continue;
                        }
                        int typeindex = si->array_multi_type.at(ttype);
                        int child_idx =
                            si->array_multi_type_child_index.at(ttype);
                        auto saved_size = target->size();
                        encode_int(env, typeindex, target);
                        if (encodevalue(
                                si->childItems[child_idx], env, &elems[i], target) ==
                            0) {
                            encoded_ok = true;
                            break;
                        }
                        target->resize(saved_size);
                    }
                    if (!encoded_ok) {
                        return 8;
                    }
                } else if (enif_is_atom(env, elem) &&
                           si->array_multi_type.count("null")) {
                    // null union member -- only `undefined` is accepted;
                    // any other atom (true/false/anything else) is not
                    // a valid Avro value here.
                    char atom[16];
                    if (enif_get_atom(
                            env, elem, atom, sizeof(atom), ERL_NIF_LATIN1) &&
                        std::strcmp(atom, "undefined") == 0) {
                        int typeindex = si->array_multi_type.at("null");
                        encode_int(env, typeindex, target);
                    } else {
                        return 8;
                    }
                } else {
                    return 8;
                }
            }
        } else {
            // complex array
            for (size_t i = 0; i < len; i++) {
                encodevalue(si->childItems[0], env, &elems[i], target);
            }
        }
        if (negative) {
            encode_long_fast(env, -static_cast<int64_t>(len), ret);
            encode_long_fast(env, static_cast<int64_t>(block_buf.size()), ret);
            ret->insert(ret->end(), block_buf.begin(), block_buf.end());
        }
        if(len > 0){
            ret->push_back(0);
        }
        // std::cout << "close array \r\n";
        return 0;
    }
    return 8;
}

// True when `val` is the atom `undefined`, erlav's spelling of Avro null.
// Atoms are immediate terms with the same value in every environment, so the
// atom is made once and compared by value (the decoder's atom_undefined does
// the same); enif_get_atom would copy the atom's text on every call, and this
// runs for every nullable union field of every record.
static inline bool
is_undefined_atom(ErlNifEnv* env, const ERL_NIF_TERM* val) {
    static const ERL_NIF_TERM undefined_atom = enif_make_atom(env, "undefined");
    return *val == undefined_atom;
}

// Writes a union branch index. zigzag(i) = 2i is one byte below 64, which is
// every real union; the general encoder is only for the pathological rest.
template <typename Buffer>
static inline void
write_union_index(ErlNifEnv* env, int index, Buffer* ret) {
    if (index >= 0 && index < 64) {
        ret->push_back(static_cast<uint8_t>(index << 1));
    } else {
        encode_int(env, index, ret);
    }
}

template <typename Buffer>
int
encodeunion(SchemaItem* si,
            ErlNifEnv* env,
            ERL_NIF_TERM* val,
            Buffer* ret) {
    // The wire index of each member is its position in the schema's member
    // list, null included (#69): see SchemaItem::union_wire_index. It used to
    // be childItems index + is_nullable, i.e. "null is always first".
    if (si->childItems.size() == 1) {
        // One non-null member (and maybe a null).
        if (si->is_nullable == 1 && is_undefined_atom(env, val)) {
            // `undefined` is Avro null. This used to fall into encodevalue
            // below and fail with the member's type-mismatch code, so a
            // ["null", T] or [T, "null"] union could only be given null by
            // leaving the key out (#69). Only the atom `undefined` takes this
            // path: any other value that does not fit still reports its error
            // instead of being silently turned into null.
            write_union_index(env, si->null_index, ret);
            return 0;
        }
        // Zigzag-encoded like every other index; the raw
        // `push_back(1 + is_nullable)` this replaces only happened to equal
        // the zigzag form for the nullable case.
        write_union_index(env, si->union_wire_index(0), ret);
        return encodevalue(si->childItems[0], env, val, ret);
    } else {
        ret->push_back(0); // reserve first for type index
        auto union_index = ret->size() - 1;
        for (size_t i = 0; i < si->childItems.size(); i++) {
            auto saved_size = ret->size();
            auto ret_code = encodevalue(si->childItems[i], env, val, ret);
            if (ret_code == 0) {
                std::array<uint8_t, 5> output;
                encodeInt32(si->union_wire_index(i), output);
                ret->at(union_index) = output[0];
                return ret_code;
            }
            // Roll back partial bytes from the failed branch
            ret->resize(saved_size);
        }
        if (si->is_nullable == 1) {
            // No member took the value: the null branch, at its own index.
            std::array<uint8_t, 5> output;
            encodeInt32(si->null_index, output);
            ret->at(union_index) = output[0];
            return 0;
        }
        return 7;
    }
    return 0;
}

template <typename Buffer>
int
encodescalar(int scalar_type,
             ErlNifEnv* env,
             ERL_NIF_TERM* val,
             Buffer* ret) {
    switch (scalar_type) {
        case 0:
            return encode_int(env, val, ret);
        case 1:
            return encode_long(env, val, ret);
        case 2:
            return encode_double(env, val, ret);
        case 3:
            return encode_float(env, val, ret);
        case 4:
            return encode_boolean(env, val, ret);
        case 5:
            return encode_string(env, val, ret);
        case 6:
            return encode_bytes(env, val, ret);
    }
    return 1;
}

// Registry of named record/enum definitions found anywhere in the schema,
// keyed by both their bare name and their namespace-qualified fullname.
// Avro resolves a bare type-name reference against the enclosing namespace
// first, falling back to the bare name (schemas without namespaces, or a
// reference already given as a fullname).
typedef std::map<std::string, json> NamedTypeRegistry;

std::string
child_namespace(const json& node, const std::string& enclosing_ns) {
    if (node.is_object() && node.contains("namespace") &&
        node["namespace"].is_string()) {
        return node["namespace"];
    }
    return enclosing_ns;
}

// Recursively walk the whole schema and record every record/enum
// definition (object with "type":"record"/"enum" and a "name") under its
// bare name and, if a namespace is in scope, its fullname too.
void
collect_named_types(json& node,
                     const std::string& enclosing_ns,
                     NamedTypeRegistry& registry) {
    if (node.is_object()) {
        if (node.contains("type") && node["type"].is_string() &&
            (node["type"] == "record" || node["type"] == "enum" ||
             node["type"] == "fixed") &&
            node.contains("name") && node["name"].is_string()) {
            std::string ns = child_namespace(node, enclosing_ns);
            std::string name = node["name"];
            registry[name] = node;
            if (!ns.empty()) {
                registry[ns + "." + name] = node;
            }
        }
        std::string next_ns = child_namespace(node, enclosing_ns);
        for (auto& item : node.items()) {
            collect_named_types(item.value(), next_ns, registry);
        }
    } else if (node.is_array()) {
        for (auto& item : node) {
            collect_named_types(item, enclosing_ns, registry);
        }
    }
}

bool
is_container_keyword(const std::string& name) {
    return name == "null" || name == "array" || name == "map" ||
           name == "record" || name == "enum" || name == "fixed";
}

// Look up a possibly-bare type name against the enclosing namespace first
// (Avro fullname resolution), then as a bare/unqualified name. Returns
// nullptr if nothing matches (left to the existing "unknown type"
// handling further down the pipeline).
const json*
lookup_named_type(const std::string& name,
                   const std::string& enclosing_ns,
                   const NamedTypeRegistry& registry) {
    if (is_scalar(name) || is_container_keyword(name)) {
        return nullptr;
    }
    std::string fullname = enclosing_ns.empty() ? name : enclosing_ns + "." + name;
    auto found = registry.find(fullname);
    if (found == registry.end()) {
        found = registry.find(name);
    }
    return found == registry.end() ? nullptr : &found->second;
}

// Forward declaration -- resolve_type_slot and resolve_named_type_refs
// are mutually recursive (a "type"/"items"/"values" slot may itself be an
// inline record with its own nested "fields"/"type" slots).
void resolve_named_type_refs(json& node,
                              const std::string& enclosing_ns,
                              NamedTypeRegistry& registry,
                              std::set<std::string>& active);

// Rewrite the "type"/"items"/"values" slot of a schema object in place:
// a bare string reference is replaced with the resolved definition (and
// the substituted definition is itself recursed into, in case it carries
// further named-type references), each string member of a union array is
// resolved individually, and inline object definitions are recursed into.
// Only these three keys ever hold type information in an Avro schema --
// other keys ("name", "doc", "default", "aliases", "symbols", ...) are
// left untouched so a field whose own name happens to collide with a type
// name is never mistaken for a type reference.
//
// `active` tracks type names currently being substituted along the
// current recursion path, so a self-/mutually-recursive Avro type (e.g. a
// linked-list-style record referencing its own name) is expanded once and
// then left as the bare name rather than recursing forever -- matching
// how encode/decode already treat a still-unresolved name (SchemaItem
// falls back to treating it as an unknown scalar rather than crashing).
void
resolve_type_slot(json& slot,
                   const std::string& enclosing_ns,
                   NamedTypeRegistry& registry,
                   std::set<std::string>& active) {
    if (slot.is_string()) {
        std::string name = slot.get<std::string>();
        if (active.count(name) == 0) {
            const json* resolved =
                lookup_named_type(name, enclosing_ns, registry);
            if (resolved != nullptr) {
                slot = *resolved;
                active.insert(name);
                resolve_named_type_refs(slot, enclosing_ns, registry, active);
                active.erase(name);
            }
        }
    } else if (slot.is_array()) {
        for (auto& item : slot) {
            resolve_type_slot(item, enclosing_ns, registry, active);
        }
    } else if (slot.is_object()) {
        resolve_named_type_refs(slot, enclosing_ns, registry, active);
    }
}

// Walk a schema object/record definition, resolving named-type references
// in its "type"/"items"/"values" slots and recursing into its "fields"
// (record) list, wherever such a definition appears (top-level schema,
// nested record, array items, map values, union member, ...).
void
resolve_named_type_refs(json& node,
                         const std::string& enclosing_ns,
                         NamedTypeRegistry& registry,
                         std::set<std::string>& active) {
    if (!node.is_object()) {
        return;
    }
    std::string next_ns = child_namespace(node, enclosing_ns);
    for (const auto& key : {"type", "items", "values"}) {
        if (node.contains(key)) {
            resolve_type_slot(node[key], next_ns, registry, active);
        }
    }
    if (node.contains("fields") && node["fields"].is_array()) {
        for (auto& field : node["fields"]) {
            resolve_named_type_refs(field, next_ns, registry, active);
        }
    }
}

void
resolve_user_types(json& data) {
    NamedTypeRegistry registry;
    std::string ns =
        data.contains("namespace") ? data["namespace"].get<std::string>() : "";
    collect_named_types(data, ns, registry);
    std::set<std::string> active;
    resolve_named_type_refs(data, ns, registry, active);
}

SchemaItem*
read_schema(std::string schemaName, bool use_negative_block_count, bool decode_sub_binaries) {
    SchemaItem* si;
    std::ifstream f(schemaName);
    json data = json::parse(f);
    resolve_user_types(data);
    si = new SchemaItem(data["name"], data["fields"], 3);
    si->init_keys();
    si->compute_wire_sizes();
    si->set_negative_block_count(use_negative_block_count);
    si->decode_sub_binaries = decode_sub_binaries;
    return si;
}

// ------ primitive encoders

uint64_t
encodeZigzag64(int64_t input) noexcept {
    // cppcheck-suppress shiftTooManyBitsSigned
    return ((input << 1) ^ (input >> 63));
}

int64_t
decodeZigzag64(uint64_t input) noexcept {
    return static_cast<int64_t>(
        ((input >> 1) ^ -(static_cast<int64_t>(input) & 1)));
}

uint32_t
encodeZigzag32(int32_t input) noexcept {
    // cppcheck-suppress shiftTooManyBitsSigned
    return ((input << 1) ^ (input >> 31));
}

int32_t
decodeZigzag32(uint32_t input) noexcept {
    return static_cast<int32_t>(
        ((input >> 1) ^ -(static_cast<int64_t>(input) & 1)));
}

// Writes directly to a raw pointer instead of a fixed std::array so callers
// that already know the destination has room (e.g. a vector pre-sized for
// the whole array) can encode straight into the final buffer -- no
// intermediate 10-byte array, no per-element vector::insert bounds/capacity
// check or memmove. Caller must guarantee at least 10 bytes are available.
size_t
encodeInt64Raw(int64_t input, uint8_t* output) noexcept {
    auto val = encodeZigzag64(input);

    const int mask = 0x7F;
    auto v = val & mask;
    size_t bytesOut = 0;
    while (val >>= 7) {
        output[bytesOut++] = (v | 0x80);
        v = val & mask;
    }

    output[bytesOut++] = v;
    return bytesOut;
}

size_t
encodeInt64(int64_t input, std::array<uint8_t, 10>& output) noexcept {
    return encodeInt64Raw(input, output.data());
}

size_t
encodeVarint(int64_t val, std::vector<uint8_t>& ret) noexcept {
    const int mask = 0x7F;
    auto v = val & mask;
    while (val >>= 7) {
        ret.push_back( (v| 0x80) );
        v = val & mask;
    }

    ret.push_back(v);
    return 1;
}

// See encodeInt64Raw -- same rationale, 32-bit/int-array counterpart.
// Caller must guarantee at least 5 bytes are available.
size_t
encodeInt32Raw(int32_t input, uint8_t* output) noexcept {
    auto val = encodeZigzag32(input);

    const int mask = 0x7F;
    auto v = val & mask;
    size_t bytesOut = 0;
    while (val >>= 7) {
        output[bytesOut++] = (v | 0x80);
        v = val & mask;
    }

    output[bytesOut++] = v;
    return bytesOut;
}

size_t
encodeInt32(int32_t input, std::array<uint8_t, 5>& output) noexcept {
    return encodeInt32Raw(input, output.data());
}

template <typename Buffer>
int
encode_int(ErlNifEnv* env, ERL_NIF_TERM* input, Buffer* ret) {
    std::array<uint8_t, 5> output;
    int32_t i32;

    if (!enif_get_int(env, *input, &i32)) {
        return 1;
    }
    auto len = encodeInt32(i32, output);
    ret->insert(ret->end(), output.data(), output.data() + len);
    return 0;
}

template <typename Buffer>
int
encode_int(ErlNifEnv* env, int input, Buffer* ret) {
    std::array<uint8_t, 5> output;
    int32_t i32;

    i32 = input;
    auto len = encodeInt32(i32, output);
    ret->insert(ret->end(), output.data(), output.data() + len);
    return 0;
}

template <typename Buffer>
int
encode_long(ErlNifEnv* env, ERL_NIF_TERM* input, Buffer* ret) {
    std::array<uint8_t, 10> output;
    long i64;

    if (!enif_get_int64(env, *input, &i64)) {
        return 2;
    }
    auto len = encodeInt64(i64, output);
    ret->insert(ret->end(), output.data(), output.data() + len);
    return 0;
}

template <typename Buffer>
int
encode_long_fast(ErlNifEnv* env, int64_t input, Buffer* ret) {
    std::array<uint8_t, 10> output;
    auto len = encodeInt64(input, output);
    ret->insert(ret->end(), output.data(), output.data() + len);
    return 0;
}

template <typename Buffer>
int
encode_float(ErlNifEnv* env, ERL_NIF_TERM* input, Buffer* ret) {
    float f;
    double dbl;
    long i64;

    if (!enif_get_double(env, *input, &dbl)) {
        if (!enif_get_int64(env, *input, &i64)) {
            return 3;
        }
        dbl = i64;
    }

    f = dbl;
    auto len = sizeof(float);
    const auto* p = reinterpret_cast<const uint8_t*>(&f);

    ret->insert(ret->end(), p, p + len);
    return 0;
}

template <typename Buffer>
int
encode_double(ErlNifEnv* env, ERL_NIF_TERM* input, Buffer* ret) {
    double dbl;
    long i64;

    if (!enif_get_double(env, *input, &dbl)) {
        if (!enif_get_int64(env, *input, &i64)) {
            return 4;
        }
        dbl = i64;
    }

    auto len = sizeof(double);
    const auto* p = reinterpret_cast<const uint8_t*>(&dbl);
    ret->insert(ret->end(), p, p + len);
    return 0;
}

template <typename Buffer>
inline int
encode_binary_data(ErlNifEnv* env, ERL_NIF_TERM* input, Buffer* ret) {
    ErlNifBinary sbin;

    if (!enif_inspect_binary(env, *input, &sbin)) {
        return 5;
    }

    auto len = sbin.size;
    auto offset = ret->size();

    if (len < 64) {
        // Fast path: zigzag of non-negative len = len * 2, fits in 1 byte
        ret->resize(offset + 1 + len);
        ret->data()[offset] = static_cast<uint8_t>(len << 1);
        memcpy(ret->data() + offset + 1, sbin.data, len);
    } else {
        std::array<uint8_t, 10> output;
        auto len2 = encodeInt64(len, output);
        ret->resize(offset + len2 + len);
        memcpy(ret->data() + offset, output.data(), len2);
        memcpy(ret->data() + offset + len2, sbin.data, len);
    }

    return 0;
}

template <typename Buffer>
int
encode_string(ErlNifEnv* env, ERL_NIF_TERM* input, Buffer* ret) {
    return encode_binary_data(env, input, ret);
}

template <typename Buffer>
int
encode_bytes(ErlNifEnv* env, ERL_NIF_TERM* input, Buffer* ret) {
    return encode_binary_data(env, input, ret);
}

template <typename Buffer>
int
encode_boolean(ErlNifEnv* env, ERL_NIF_TERM* input, Buffer* ret) {
    bool bl;

    if (!enif_get_bool(env, input, &bl)) {
        return 6;
    }

    ret->push_back(bl ? 1 : 0);
    return 0;
}

inline int
enif_get_bool(ErlNifEnv* env, ERL_NIF_TERM* term, bool* cond) {
    char atom[256];
    int len;
    if ((len = enif_get_atom(env, *term, atom, sizeof(atom), ERL_NIF_LATIN1)) ==
        0) {
        return false;
    }

    *cond = (std::strcmp(atom, "false") != 0 && std::strcmp(atom, "nil") != 0);

    return true;
}
} // namespace mkh_avro2
