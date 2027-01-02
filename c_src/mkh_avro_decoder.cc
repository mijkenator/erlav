#include "mkh_avro_decoder.hh"

#include <algorithm>
#include <climits>


namespace mkh_avro2 {

// Atom terms are immediates, valid in any env, so look each one up in the
// VM's atom table once instead of on every decoded null/boolean (each
// enif_make_atom takes the atom table's read lock and hashes the name).
// Function-local statics are initialised thread-safely on first use.
static inline ERL_NIF_TERM atom_undefined(ErlNifEnv* env) {
    static const ERL_NIF_TERM a = enif_make_atom(env, "undefined");
    return a;
}
static inline ERL_NIF_TERM atom_true(ErlNifEnv* env) {
    static const ERL_NIF_TERM a = enif_make_atom(env, "true");
    return a;
}
static inline ERL_NIF_TERM atom_false(ErlNifEnv* env) {
    static const ERL_NIF_TERM a = enif_make_atom(env, "false");
    return a;
}



// Malformed / truncated input (#30): every read is checked against the end of
// the input buffer and fails with {error, Msg, Code} instead of reading past
// it. Code 13 follows the existing decode-time codes (10 unresolved member
// type, 12 duplicate field); 14 covers a length or count that is negative.
static constexpr const char* TRUNCATED_MSG = "Decode: unexpected end of input";
static constexpr uint32_t TRUNCATED_CODE = 13;
static constexpr const char* NEGATIVE_LENGTH_MSG = "Decode: invalid negative length or count";
static constexpr uint32_t NEGATIVE_LENGTH_CODE = 14;
// A union branch index read off the wire that names no member of the union
// (#38). 15 follows the codes above.
static constexpr uint32_t UNION_INDEX_CODE = 15;

// An array/map block whose elements cannot fit in the remaining input, or
// more zero-width items than the per-decode budget allows (#40). 16 follows
// the codes above.
static constexpr uint32_t BLOCK_COUNT_CODE = 16;
// An array whose item type the decoder cannot handle (#41). 17 follows above.
static constexpr uint32_t UNSUPPORTED_ITEMS_CODE = 17;
static constexpr const char* BLOCK_COUNT_MSG =
    "Decode: array/map block count exceeds the remaining input";

// Items that occupy no bytes on the wire (an empty record, fixed(0), ...) are
// the one case a block count cannot be bounded by the remaining input: a few
// bytes can claim any number of them, and each still costs a term here. So
// they draw on a budget shared by the whole decode call, not per array (an
// array of arrays of them would otherwise multiply). 2^20 items is ~16 MB of
// terms and far beyond any realistic use. A NIF runs to completion on one
// scheduler thread without re-entering the decoder, so a thread_local is safe.
static constexpr uint64_t ZERO_WIDTH_ITEM_BUDGET = 1u << 20;
static thread_local uint64_t zero_width_items_left = ZERO_WIDTH_ITEM_BUDGET;

void reset_decode_budget() {
    zero_width_items_left = ZERO_WIDTH_ITEM_BUDGET;
}

[[noreturn]] static void throw_union_index(int64_t index, size_t first, size_t last_plus_one) {
    throw mkh_avro::AvroException(
        "Decode: union branch index " + std::to_string(index) +
            " out of range (valid " + std::to_string(first) + ".." +
            std::to_string(last_plus_one == 0 ? 0 : last_plus_one - 1) + ")",
        UNION_INDEX_CODE);
}

ERL_NIF_TERM  decode(ErlNifEnv* env, SchemaItem* si, std::vector<uint8_t>::iterator& it, std::vector<uint8_t>::iterator end) {
    ERL_NIF_TERM ret = enif_make_new_map(env);
    ERL_NIF_TERM map_out;

    for(SchemaItem* si_e : si->childItems){
        //std::cout << "Field: " << si_e->obj_name << "  | type: " << si_e->obj_type << " | scalar_type: " << si_e->scalar_type  << "\r\n";
        if(si_e->obj_type == 0 && si_e->scalar_type >= 0){ // decode simple scalar
            ERL_NIF_TERM value;
            ERL_NIF_TERM key;
            unsigned char* key_data;
            auto len = si_e->obj_name.length();
            key_data = enif_make_new_binary(env, len, &key);
            memcpy(key_data, si_e->obj_name.c_str(), len);
            value = decode_scalar(env, si_e->scalar_type, it, end);
            if(enif_make_map_put(env, ret, key, value, &map_out)){
                ret = map_out;
            }
        }
    }

    return ret;
}

ERL_NIF_TERM decode_scalar(ErlNifEnv* env, int sctype, std::vector<uint8_t>::iterator& it, std::vector<uint8_t>::iterator end) {
    if((sctype == 1) || (sctype == 0)){
        int64_t ret = decodeLong(it, end);
        ErlNifSInt64 retn = ret;
        return enif_make_int64(env, retn);
    }else if(sctype == 2){ // double
        double ret = decode_double(it, end);
        return enif_make_double(env, ret);
    }else if(sctype == 3){ // float
        float ret = decode_float(it, end);
        double retd = ret;
        return enif_make_double(env, retd);
    }
    return enif_make_badarg(env);
}

int64_t decodeLong(std::vector<uint8_t>::iterator& it, std::vector<uint8_t>::iterator end) {
    uint64_t encoded = 0;
    int shift = 0;
    uint8_t u;

    do {
        if (shift >= 64) {
            throw std::invalid_argument("Invalid Avro varint");
        }
        if (it == end) {
            throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
        }
        u = *it;
        ++it;
        encoded |= static_cast<uint64_t>(u & 0x7f) << shift;
        shift += 7;
    } while (u & 0x80);

    return decodeZigzag64(encoded);
}

float decode_float(std::vector<uint8_t>::iterator& it, std::vector<uint8_t>::iterator end){
    if (end - it < static_cast<std::ptrdiff_t>(sizeof(float))) {
        throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
    }
    std::array<uint8_t, sizeof(float)> vect2;
    for (long unsigned int i=0; i < sizeof(float); i++) {
        vect2[i] = *it;
        ++it;
    }
    const float* ret = reinterpret_cast<const float*>(&vect2);
    return *ret;
}

double decode_double(std::vector<uint8_t>::iterator& it, std::vector<uint8_t>::iterator end){
    if (end - it < static_cast<std::ptrdiff_t>(sizeof(double))) {
        throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
    }
    std::array<uint8_t, sizeof(double)> vect2;
    for (long unsigned int i=0; i < sizeof(double); i++) {
        vect2[i] = *it;
        ++it;
    }
    const double* ret = reinterpret_cast<const double*>(&vect2);
    return *ret;
}

//
//  ------------------------ pointer functions
//


ERL_NIF_TERM  decode(ErlNifEnv* env, SchemaItem* si, uint8_t*& it, const DecodeCtx& ctx) {
    // Collect keys/values and build the map once with
    // enif_make_map_from_arrays, instead of one enif_make_map_put per field
    // (each put re-walks/copies the partial map and re-compares keys -- the
    // dominant cost of decoding a wide record). Field names are unique
    // (enforced at schema-init, see init_keys_with_env), so the
    // duplicate-key failure mode of from_arrays cannot occur.
    static constexpr size_t STACK_CAP = 64;
    const size_t nchildren = si->childItems.size();
    ERL_NIF_TERM stack_keys[STACK_CAP];
    ERL_NIF_TERM stack_vals[STACK_CAP];
    std::vector<ERL_NIF_TERM> heap_keys, heap_vals;
    ERL_NIF_TERM* keys = stack_keys;
    ERL_NIF_TERM* vals = stack_vals;
    if (nchildren > STACK_CAP) {
        heap_keys.resize(nchildren);
        heap_vals.resize(nchildren);
        keys = heap_keys.data();
        vals = heap_vals.data();
    }
    size_t n = 0;
    // Write each field into its term-order slot so that
    // enif_make_map_from_arrays gets sorted keys (#118). Empty for records
    // too wide to be a flatmap: those keep schema order.
    const uint32_t* slot =
        si->decode_key_slot.empty() ? nullptr : si->decode_key_slot.data();

    for(SchemaItem* si_e : si->childItems){
        // A scalar-typed field with no resolvable scalar type, or an
        // unknown obj_type, has always been skipped (no key emitted).
        if (!si_e->is_decoded_field()) continue;

        const size_t at = slot ? slot[n] : n;
        auto len = si_e->obj_name.length();
        unsigned char* key_data = enif_make_new_binary(env, len, &keys[at]);
        memcpy(key_data, si_e->obj_name.data(), len);
        vals[at] = decodevalue(env, si_e, it, ctx);
        n++;
    }

    ERL_NIF_TERM ret;
    if (!enif_make_map_from_arrays(env, keys, vals, n, &ret)) {
        throw mkh_avro::AvroException("Record decode: duplicate field name", 12);
    }
    return ret;
}

ERL_NIF_TERM decodevalue(ErlNifEnv* env, SchemaItem* si, uint8_t*& it, const DecodeCtx& ctx) {
    switch (si->obj_type) {
        case 0:
            return decode_scalar(env, si->scalar_type, it, ctx);
        case 1:
            return decode_union(env, si, it, ctx);
        case 2:
            return decode_array(env, si, it, ctx);
        case 3:
            return decode_record(env, si, it, ctx);
        case 4:
            return decode_map(env, si, it, ctx);
        case 5: // enym
            return decode_enum(env, si, it, ctx);
        case 6: // fixed
            return decode_fixed(env, si, it, ctx);
        default:
            mkh_avro::throw_unknown_obj_type("decodevalue", si->obj_type);
    }
}

ERL_NIF_TERM decode_record(ErlNifEnv* env, SchemaItem * si, uint8_t*& it, const DecodeCtx& ctx) {
    //std::cout << "Decode record" << " \r\n";
    return decode(env, si, it, ctx);
}

ERL_NIF_TERM decode_enum(ErlNifEnv* env, SchemaItem * si, uint8_t*& it, const DecodeCtx& ctx) {
    ERL_NIF_TERM str_ret;
    uint32_t valueNumber = decodeInt32(it, ctx.end);
    // const& -- this used to copy the symbol's std::string on every decode.
    const auto& val = si->array_multi_type_reverse.at(valueNumber);

    auto len = val.length();
    unsigned char* str_data;
    str_data = enif_make_new_binary(env, len, &str_ret);
    memcpy(str_data, val.data(), len);

    return str_ret;
}

// Avro "fixed" -- exactly si->fixed_size bytes, with no wire-encoded
// length prefix (unlike decode_string's bytes/string, whose length is
// read from the data). See #39.
ERL_NIF_TERM decode_fixed(ErlNifEnv* env, SchemaItem * si, uint8_t*& it, const DecodeCtx& ctx) {
    ERL_NIF_TERM bin_ret;
    unsigned char* bin_data;
    if (si->fixed_size < 0 ||
        static_cast<uint64_t>(si->fixed_size) > static_cast<uint64_t>(ctx.end - it)) {
        throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
    }
    bin_data = enif_make_new_binary(env, si->fixed_size, &bin_ret);
    memcpy(bin_data, it, si->fixed_size);
    it += si->fixed_size;
    return bin_ret;
}

// Key/value gather buffer for decode_map: the first STACK_CAP entries live
// on the stack (a std::vector would heap-allocate twice per call, which made
// 3-entry maps ~55% slower than the old put loop); larger maps spill to the
// heap.
struct MapEntries {
    static constexpr size_t STACK_CAP = 16;
    ERL_NIF_TERM skeys[STACK_CAP];
    ERL_NIF_TERM svals[STACK_CAP];
    std::vector<ERL_NIF_TERM> hkeys, hvals;
    size_t n = 0;
    void add(ERL_NIF_TERM k, ERL_NIF_TERM v) {
        if (n < STACK_CAP) {
            skeys[n] = k;
            svals[n] = v;
        } else {
            if (n == STACK_CAP) {
                hkeys.assign(skeys, skeys + STACK_CAP);
                hvals.assign(svals, svals + STACK_CAP);
            }
            hkeys.push_back(k);
            hvals.push_back(v);
        }
        n++;
    }
    ERL_NIF_TERM* keys() { return n <= STACK_CAP ? skeys : hkeys.data(); }
    ERL_NIF_TERM* vals() { return n <= STACK_CAP ? svals : hvals.data(); }
};

ERL_NIF_TERM decode_map(ErlNifEnv* env, SchemaItem * si, uint8_t*& it, const DecodeCtx& ctx) {
    // Entries are gathered, then the map is built once for larger maps (see
    // decode() for why enif_make_map_put per entry is slow). Unlike record
    // field names, map keys on the wire are not guaranteed unique;
    // enif_make_map_from_arrays fails on a duplicate, so fall back to the
    // sequential put loop (last occurrence wins) in that case to keep
    // behaviour identical.
    MapEntries entries;
    // Loop over blocks instead of a single upfront count: a block header's
    // count may be negative (erlavro's usual form -- see #15), in which
    // case decode_block_count also consumes the following block-byte-length
    // long and returns the (positive) item count for that block. A count of
    // 0 ends the map -- this also covers the empty-map case (first block
    // read is 0) without any separate "was there a terminator" check.
    if (si->values_are_union) {
        // Map values are a union (e.g. {"values": ["null", "string"]}) --
        // every value has a per-entry union type-index byte on the wire
        // that decode_union already knows how to read (it reads
        // si->is_nullable/si->childItems directly, which read_internal_types
        // populated on this very SchemaItem the same way it would for a
        // nullable/union record field). Checked before obj_field, since
        // values_are_union can be true alongside either has_child_items (a
        // non-null complex union member) or a scalar
        // obj_field (the union's non-null scalar member) -- neither of the
        // two branches below knows to read the discriminator byte, and
        // misreading it as the start of the next value corrupts the
        // cursor for everything decoded after (previously a VM-crashing
        // garbage length handed to enif_make_new_binary). See #32.
        for (;;) {
            int64_t mapLen = decode_block_count(it, ctx.end, si->min_item_wire_size);
            if (mapLen == 0) break;
            for (int64_t i = 0; i < mapLen; i++) {
                ERL_NIF_TERM k = decode_scalar(env, 5, it, ctx); // map keys always strings
                entries.add(k, decode_union(env, si, it, ctx));
            }
        }
    } else if (!si->has_child_items) { // map of scalars
        for (;;) {
            int64_t mapLen = decode_block_count(it, ctx.end, si->min_item_wire_size);
            if (mapLen == 0) break;
            for (int64_t i = 0; i < mapLen; i++) {
                ERL_NIF_TERM k = decode_scalar(env, 5, it, ctx); // map keys always strings
                entries.add(k, decode_scalar(env, si->scalar_type, it, ctx));
            }
        }
    } else {
        for (;;) {
            int64_t mapLen = decode_block_count(it, ctx.end, si->min_item_wire_size);
            if (mapLen == 0) break;
            for (int64_t i = 0; i < mapLen; i++) {
                ERL_NIF_TERM k = decode_scalar(env, 5, it, ctx); // map keys always strings
                entries.add(k, decodevalue(env, si->childItems[0], it, ctx));
            }
        }
    }

    // Tiny maps are faster through the put loop: from_arrays has a fixed
    // setup cost (key sort + dedup) that only pays off once the put loop's
    // per-put copy/compare work grows. Using from_arrays for *every* map
    // made the OpenRTB fixture (whose maps are almost all 1-2 entries)
    // ~25% slower than the put loop; 4+ entries were consistently faster
    // (4: ~35%, 128: ~3x). 3 entries was not cleanly separated by the
    // measurements, so the threshold of 4 is a conservative pick, not a
    // measured optimum -- see docs/decode-map-build-perf.md.
    static constexpr size_t FROM_ARRAYS_MIN_ENTRIES = 4;
    ERL_NIF_TERM ret;
    if (entries.n >= FROM_ARRAYS_MIN_ENTRIES &&
        enif_make_map_from_arrays(
            env, entries.keys(), entries.vals(), entries.n, &ret)) {
        return ret;
    }
    ret = enif_make_new_map(env);
    ERL_NIF_TERM map_out;
    for (size_t i = 0; i < entries.n; i++) {
        if (enif_make_map_put(env, ret, entries.keys()[i], entries.vals()[i], &map_out)) {
            ret = map_out;
        }
    }
    return ret;
}

ERL_NIF_TERM decode_array(ErlNifEnv* env, SchemaItem * si, uint8_t*& it, const DecodeCtx& ctx) {
    std::vector<ERL_NIF_TERM> decoded_list;
    /*std::cout << "complex ARRAY union type " << si->array_type << "\r\n";
    std::cout << "si->obj_type:" << std::to_string(si->obj_type) << "\r\n";
    std::cout << "si->scalar_type:" << std::to_string(si->scalar_type) << "\r\n";
    std::cout << "si->obj_field:" << si->obj_field << "\r\n";
    std::cout << "si->obj_simple_type:" << std::to_string(si->obj_simple_type) << "\r\n";
    std::cout << "si->array_type:" << std::to_string(si->array_type) << "\r\n";
    auto child_len = si->childItems.size();
    std::cout << "child len:" << child_len << "\r\n";
    std::cout << "----------------------------------- \r\n";*/

    // Loop over blocks instead of a single upfront count: a block header's
    // count may be negative (erlavro's usual form -- see #15), in which
    // case decode_block_count also consumes the following block-byte-length
    // long and returns the (positive) item count for that block. A count of
    // 0 ends the array -- this also covers the empty-array case (first
    // block read is 0) without any separate "was there a terminator" check.
    if (!si->has_child_items) {
        auto st = get_scalar_type(si->obj_field);
        //std::cout << "simple array: type --> " << st << " \r\n";
        for (;;) {
            int64_t arrayLen = decode_block_count(it, ctx.end, si->min_item_wire_size);
            if (arrayLen == 0) break;
            for (int64_t i = 0; i < arrayLen; i++) {
                decoded_list.push_back(decode_scalar(env, st, it, ctx));
            }
        }
        return enif_make_list_from_array(env, decoded_list.data(), decoded_list.size());

    } else if (si->has_child_items && si->array_type == 1) {
        //std::cout << "complex ARRAY \r\n";
        for (;;) {
            int64_t arrayLen = decode_block_count(it, ctx.end, si->min_item_wire_size);
            if (arrayLen == 0) break;
            for (int64_t i = 0; i < arrayLen; i++) {
                int64_t type_index = decodeLong(it, ctx.end);
                //std::cout << "Type index:" << std::to_string(type_index) << "\r\n";
                // find(), not operator[]: operator[] inserts an empty entry
                // for an unknown key into this *shared, cached* SchemaItem
                // (permanent growth per distinct bad index, and a data race
                // when two schedulers decode at once). The range test comes
                // first because the map's key is an int: a 64-bit wire value
                // of 2^32+1 would otherwise narrow to 1. See #38.
                const auto member =
                    (type_index >= 0 && type_index <= INT_MAX)
                        ? si->array_multi_type_reverse.find(static_cast<int>(type_index))
                        : si->array_multi_type_reverse.end();
                if (member == si->array_multi_type_reverse.end()) {
                    throw_union_index(type_index, 0, si->array_multi_type_reverse.size());
                }
                const std::string& eletype = member->second;
                //std::cout << "Type name:" << eletype << "\r\n";
                if((eletype == "string")||(eletype == "long")||(eletype == "double")){
                    decoded_list.push_back(decode_scalar(env, get_scalar_type(eletype), it, ctx));
                }else if(eletype == "null"){
                    decoded_list.push_back(atom_undefined(env));
                }else if(eletype == "array"){
                    int child_idx = si->array_multi_type_child_index.at("array");
                    decoded_list.push_back(decode_array(env, si->childItems[child_idx], it, ctx));
                }else if((eletype == "record")||(eletype == "map")||(eletype == "enum")){
                    int child_idx = si->array_multi_type_child_index.at(eletype);
                    decoded_list.push_back(decodevalue(env, si->childItems[child_idx], it, ctx));
                }else{
                    // Unresolved/unrecognized union member name -- fail loudly
                    // rather than silently skipping the element (which would
                    // desync the read cursor for everything decoded after
                    // this array) and rather than handing
                    // enif_make_list_from_array uninitialized memory to
                    // interpret as ERL_NIF_TERM values.
                    throw mkh_avro::AvroException(
                        "Array union: unresolved member type '" + eletype + "'",
                        10);
                }
            }
        }
        return enif_make_list_from_array(env, decoded_list.data(), decoded_list.size());
    } else {
        // complex array - no support for union types yet
        //std::cout << "complex array 2 \r\n";
        auto child_len = si->childItems.size();
        //std::cout << "child scalar_type: " << std::to_string(si->childItems[0]->scalar_type) << "\r\n";
        //std::cout << "child obj_field: " << si->childItems[0]->obj_field << "\r\n";

        // obj_type == 2 (array) must be checked explicitly here, not just
        // "does this child look scalar-shaped" (scalar_type > 0 &&
        // !has_child_items) -- a map-of-scalars or fixed SchemaItem
        // also has a scalar-looking scalar_type/obj_field (a map's own
        // scalar_type/obj_field describe its *values*, per decode_map's
        // "!has_child_items" convention), so array<map<string>> used
        // to satisfy this condition and get routed into decode_array on a
        // map schema -- an immediate cursor desync that crashed the VM via
        // a garbage length handed to enif_make_new_binary. See #44.
        if((child_len == 1) && (si->childItems[0]->obj_type == 2) &&
           (si->childItems[0]->scalar_type > 0) &&
           (!si->childItems[0]->has_child_items)){
            // array of simple arrays
            for (;;) {
                int64_t arrayLen = decode_block_count(it, ctx.end, si->min_item_wire_size);
                if (arrayLen == 0) break;
                for (int64_t i = 0; i < arrayLen; i++) {
                    decoded_list.push_back(decode_array(env, si->childItems[0], it, ctx));
                }
            }
            return enif_make_list_from_array(env, decoded_list.data(), decoded_list.size());

        }else if(child_len == 1){
            // Array of 1 complex type -- dispatch each element through
            // decodevalue(), which switches on obj_type to the right
            // decoder (decode_array/decode_record/decode_map/decode_enum/
            // decode_fixed/decode_union), mirroring encodearray's matching
            // complex-array branch (mkh_avro2.hh), which already calls
            // encodevalue() the same way.
            //
            // Previously this called decode() (the record-field-loop
            // decoder) unconditionally for anything that wasn't itself an
            // array, which only "worked" for array<record> by coincidence
            // (decode()'s childItems-as-record-fields loop happens to match
            // what a record decode needs) -- array<map> desynced the cursor
            // and crashed the VM via a garbage length handed to
            // enif_make_new_binary, and array<fixed>/array<enum> silently
            // decoded every element to an empty map instead of throwing or
            // reading the right bytes. See #44.
            for (;;) {
                int64_t arrayLen = decode_block_count(it, ctx.end, si->min_item_wire_size);
                if (arrayLen == 0) break;
                for (int64_t i = 0; i < arrayLen; i++) {
                    decoded_list.push_back(decodevalue(env, si->childItems[0], it, ctx));
                }
            }
            return enif_make_list_from_array(env, decoded_list.data(), decoded_list.size());
        }else{
            // No children (or several) and not a union: nothing here knows
            // how to decode the items. This used to fall through to
            // `return undefined` without consuming any input, which both
            // reported a value that was never decoded and desynced every
            // field after the array (#41). It was reached by an array whose
            // item type was the bare name "complex" (a record of that name
            // referring to itself), because "complex" was also the marker for
            // "described by childItems"; that marker is now SchemaItem::
            // has_child_items (#71), so such an array takes the scalar branch
            // above like any other unresolved name. I found no schema that
            // reaches this branch any more, but it stays as the guard: an
            // item type nothing here can decode must be an error, never a
            // silent `undefined`.
            throw mkh_avro::AvroException(
                "Array decode: unsupported item type (" +
                    std::to_string(child_len) +
                    " child schema items; a recursive or unresolved type "
                    "reference?)",
                UNSUPPORTED_ITEMS_CODE);
        }
    }
}

// Reads a union's branch index and returns the member it selects, or nullptr
// for the null branch of a nullable union. Shared by decode_union, skipvalue
// and project_value so all three treat a bad index identically.
//
// The branch index comes straight off the wire. It used to index
// si->childItems with no range check (heap over-read / wild pointer
// dereference on a bad index -- #38). A negative index wraps to a huge
// unsigned value here and is rejected by the same size comparison.
static inline SchemaItem* select_union_branch(SchemaItem* si, uint8_t*& it, const DecodeCtx& ctx) {
    const uint32_t childNumber = static_cast<uint32_t>(decodeInt32(it, ctx.end));
    // The wire index is the member's position in the schema's list, null
    // included, so the null branch is at null_index and the members after it
    // are shifted by one (#69). Valid range: 0 .. union_member_count()-1.
    if(childNumber >= si->union_member_count()){
        throw_union_index(static_cast<int32_t>(childNumber), 0, si->union_member_count());
    }
    if(si->is_nullable == 1 && childNumber == static_cast<uint32_t>(si->null_index)){
        return nullptr;
    }
    return si->childItems[si->union_child_index(childNumber)];
}

ERL_NIF_TERM decode_union(ErlNifEnv* env, SchemaItem * si, uint8_t*& it, const DecodeCtx& ctx) {
    SchemaItem* child = select_union_branch(si, it, ctx);
    if(child == nullptr){
        return atom_undefined(env);
    }
    if(child->scalar_type >= 0 && child->obj_type == 0){
        return decode_scalar(env, child->scalar_type, it, ctx);
    }
    return decodevalue(env, child, it, ctx);
}

ERL_NIF_TERM decode_scalar(ErlNifEnv* env, int sctype, uint8_t*& it, const DecodeCtx& ctx) {
    if((sctype == 1) || (sctype == 0)){
        int64_t ret = decodeLong(it, ctx.end);
        ErlNifSInt64 retn = ret;
        return enif_make_int64(env, retn);
    }else if(sctype == 2){ // double
        double ret = decode_double(it, ctx.end);
        return enif_make_double(env, ret);
    }else if(sctype == 3){ // float
        float ret = decode_float(it, ctx.end);
        double retd = ret;
        return enif_make_double(env, retd);
    }else if(sctype == 4){ // boolean
        return decode_boolean(env, it, ctx.end);
    }else if(sctype == 5){ // string
        return decode_string(env, it, ctx);
    }else if(sctype == 6){ // bytes
        return decode_string(env, it, ctx);
    }
    return enif_make_badarg(env);
}

ERL_NIF_TERM decode_boolean(ErlNifEnv* env, uint8_t*& it, const uint8_t* end) {
    if (it >= end) {
        throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
    }
    uint8_t bool_val = *it;
    it++;
    return bool_val == 1 ? atom_true(env) : atom_false(env);
}

// Strings at least this long are returned as sub-binaries of the input when
// the schema was initialised with `decode_sub_binaries` (#74). 65 is the
// smallest size the BEAM stores as a reference-counted binary: below that a
// heap binary is cheaper than a sub-binary reference, and copying is faster.
static constexpr uint64_t SUB_BINARY_MIN_LEN = 65;

// Largest chunk `decode_chunked_strings` allocates (#117). Strings longer than
// half of it get their own binary, so a chunk is never mostly one string.
// 16 KiB and 64 KiB measured alike on OpenRTB and array/map<string>; capping a
// chunk at the remaining input is what kept small fixed chunks from being
// erratic.
static constexpr size_t CHUNKED_STRINGS_MAX = 64 * 1024;

ERL_NIF_TERM decode_string(ErlNifEnv* env, uint8_t*& it, const DecodeCtx& ctx) {
    ERL_NIF_TERM str_ret;

    auto len = decodeLong(it, ctx.end);

    if (len < 0) {
        throw mkh_avro::AvroException(NEGATIVE_LENGTH_MSG, NEGATIVE_LENGTH_CODE);
    }
    if (static_cast<uint64_t>(len) > static_cast<uint64_t>(ctx.end - it)) {
        throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
    }

    // Opt-in: point into the input binary instead of allocating and copying a
    // refc binary (about half of the decode time for long strings is the
    // BEAM allocator). The result keeps the whole input binary alive.
    if (ctx.sub_binaries && static_cast<uint64_t>(len) >= SUB_BINARY_MIN_LEN) {
        str_ret = enif_make_sub_binary(env, ctx.input,
                                       static_cast<size_t>(it - ctx.base),
                                       static_cast<size_t>(len));
        it += len;
        return str_ret;
    }

    // Opt-in (#117): copy into a chunk binary shared by the strings of this
    // decode call and return a sub-binary of it -- one allocation per chunk
    // instead of one refc binary per string. A kept string pins its chunk
    // (at most CHUNKED_STRINGS_MAX bytes, and never more than the input that
    // was left when the chunk was started), not the whole input.
    if (ctx.chunked_strings && static_cast<uint64_t>(len) >= SUB_BINARY_MIN_LEN &&
        static_cast<uint64_t>(len) <= CHUNKED_STRINGS_MAX / 2) {
        const size_t n = static_cast<size_t>(len);
        if (ctx.chunk_size - ctx.chunk_used < n) {
            // `it` is at the string's first byte, so the remaining input
            // (this string included) bounds every string still to come.
            const size_t size = std::min(CHUNKED_STRINGS_MAX,
                                         static_cast<size_t>(ctx.end - it));
            ctx.chunk_data = enif_make_new_binary(env, size, &ctx.chunk);
            ctx.chunk_size = size;
            ctx.chunk_used = 0;
        }
        memcpy(ctx.chunk_data + ctx.chunk_used, it, n);
        str_ret = enif_make_sub_binary(env, ctx.chunk, ctx.chunk_used, n);
        ctx.chunk_used += n;
        it += n;
        return str_ret;
    }

    unsigned char* str_data;
    str_data = enif_make_new_binary(env, len, &str_ret);
    memcpy(str_data, it, len);
    it += len;

    return str_ret;
}

int64_t decodeLong(uint8_t*& it, const uint8_t* end) {
    uint64_t encoded = 0;
    int shift = 0;
    uint8_t u;

    do {
        if (shift >= 64) {
            throw std::invalid_argument("Invalid Avro varint");
        }
        if (it >= end) {
            throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
        }
        u = *it;
        ++it;
        encoded |= static_cast<uint64_t>(u & 0x7f) << shift;
        shift += 7;
    } while (u & 0x80);

    return decodeZigzag64(encoded);
}

// Reads one Avro array/map block header. A positive count means that many
// items follow directly. Avro also permits a negative count -N: a signed
// long giving the block's encoded byte length follows immediately (unused
// here -- items are decoded one at a time rather than skipped by byte
// offset), then N items. erlavro's encoder emits this negative form for
// essentially every array/map it writes (see #15), so decode_array/
// decode_map must handle both. Returns the item count for this block; 0
// means "no more blocks" -- the array/map terminator.
int64_t decode_block_count(uint8_t*& it, const uint8_t* end, size_t min_item_wire_size,
                           int64_t* block_bytes_out) {
    int64_t count = decodeLong(it, end);
    int64_t block_bytes = -1; // only present in the negative form
    if (block_bytes_out) *block_bytes_out = -1;
    if (count < 0) {
        block_bytes = decodeLong(it, end);
        if (count == INT64_MIN) {
            // -INT64_MIN is not representable (signed overflow).
            throw mkh_avro::AvroException(NEGATIVE_LENGTH_MSG, NEGATIVE_LENGTH_CODE);
        }
        count = -count;
    }
    if (count == 0) {
        return 0; // terminator
    }

    const uint64_t remaining = static_cast<uint64_t>(end - it);
    // The negative form's byte length is the size of the items that follow:
    // it cannot be negative or larger than what is left of the input (it used
    // to be read and ignored).
    if (block_bytes != -1 && (block_bytes < 0 || static_cast<uint64_t>(block_bytes) > remaining)) {
        throw mkh_avro::AvroException(BLOCK_COUNT_MSG, BLOCK_COUNT_CODE);
    }

    if (min_item_wire_size > 0) {
        // Every item takes at least min_item_wire_size bytes, so a block of
        // `count` items needs count * min_item_wire_size bytes of input.
        // Divide instead of multiplying so a huge count cannot overflow. The
        // common case (min size 1: longs, strings, unions...) needs no
        // division, which matters because this runs for every non-empty
        // array and a 64-bit divide is ~30 cycles.
        const uint64_t max_items =
            (min_item_wire_size == 1) ? remaining : remaining / min_item_wire_size;
        if (static_cast<uint64_t>(count) > max_items) {
            throw mkh_avro::AvroException(BLOCK_COUNT_MSG, BLOCK_COUNT_CODE);
        }
    } else {
        // Zero-width items: the input says nothing about how many there are.
        if (static_cast<uint64_t>(count) > zero_width_items_left) {
            throw mkh_avro::AvroException(BLOCK_COUNT_MSG, BLOCK_COUNT_CODE);
        }
        zero_width_items_left -= static_cast<uint64_t>(count);
    }
    if (block_bytes_out) *block_bytes_out = block_bytes;
    return count;
}

int32_t decodeInt32(uint8_t*& it, const uint8_t* end) {
    uint32_t encoded = 0;
    int shift = 0;
    uint8_t u;

    do {
        if (shift >= 32) {
            throw std::invalid_argument("Invalid Avro varint");
        }
        if (it >= end) {
            throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
        }
        u = *it;
        ++it;
        // The 5th byte carries bits 28..34; bits 32..34 do not fit and used
        // to be dropped silently, so a wire value of 2^32+1 aliased to 1 --
        // enough to slip a bogus union/enum index past a range check (#38).
        if (shift == 28 && (u & 0x70)) {
            throw std::invalid_argument("Invalid Avro varint");
        }
        encoded |= static_cast<uint64_t>(u & 0x7f) << shift;
        shift += 7;
    } while (u & 0x80);

    return decodeZigzag32(encoded);
}

int64_t decodeVarint(uint8_t*& it, const uint8_t* end) {
    uint64_t encoded = 0;
    int shift = 0;
    uint8_t u;

    do {
        if (shift >= 64) {
            throw std::invalid_argument("Invalid Avro varint");
        }
        if (it >= end) {
            throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
        }
        u = *it;
        ++it;
        encoded |= static_cast<uint64_t>(u & 0x7f) << shift;
        shift += 7;
    } while (u & 0x80);

    return encoded;
}

float decode_float(uint8_t*& it, const uint8_t* end){
    if (static_cast<size_t>(end - it) < sizeof(float)) {
        throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
    }
    std::array<uint8_t, sizeof(float)> vect2;
    for (long unsigned int i=0; i < sizeof(float); i++) {
        vect2[i] = *it;
        ++it;
    }
    const float* ret = reinterpret_cast<const float*>(&vect2);
    return *ret;
}

double decode_double(uint8_t*& it, const uint8_t* end){
    if (static_cast<size_t>(end - it) < sizeof(double)) {
        throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
    }
    std::array<uint8_t, sizeof(double)> vect2;
    for (long unsigned int i=0; i < sizeof(double); i++) {
        vect2[i] = *it;
        ++it;
    }
    const double* ret = reinterpret_cast<const double*>(&vect2);
    return *ret;
}

// ------------------------------------------------ partial decode (#53)
//
// skipvalue() must consume exactly the bytes decodevalue() would for the same
// SchemaItem, including its quirks (a scalar_type decode_scalar does not know
// consumes nothing; a record field without a decodable type is not on the
// wire). Every function below mirrors the decoder of the same name.

// A shape or scalar type the full decoder cannot decode (#41: decode_array
// returns `undefined` without consuming a byte; an unknown scalar type makes
// decode_scalar return a badarg). Skipping must not guess.
static constexpr uint32_t UNSUPPORTED_SHAPE_CODE = 17;

static inline void skip_bytes(uint8_t*& it, const DecodeCtx& ctx, uint64_t n) {
    if (n > static_cast<uint64_t>(ctx.end - it)) {
        throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
    }
    it += n;
}

static inline void skip_string(uint8_t*& it, const DecodeCtx& ctx) {
    const int64_t len = decodeLong(it, ctx.end);
    if (len < 0) {
        throw mkh_avro::AvroException(NEGATIVE_LENGTH_MSG, NEGATIVE_LENGTH_CODE);
    }
    skip_bytes(it, ctx, static_cast<uint64_t>(len));
}

static void skip_scalar(int sctype, uint8_t*& it, const DecodeCtx& ctx) {
    switch (sctype) {
        case 0: case 1: decodeLong(it, ctx.end); break; // int, long
        case 2: skip_bytes(it, ctx, 8); break;          // double
        case 3: skip_bytes(it, ctx, 4); break;          // float
        case 4: skip_bytes(it, ctx, 1); break;          // boolean
        case 5: case 6: skip_string(it, ctx); break;    // string, bytes
        default:
            // decode_scalar hands the BEAM a badarg for a scalar type it does
            // not know (e.g. "items": "array" with no items), so the full
            // decode fails. Skipping must fail too: carrying on would leave
            // the cursor wherever the garbage schema put it.
            throw mkh_avro::AvroException(
                "Decode: scalar type not supported", UNSUPPORTED_SHAPE_CODE);
    }
}

// Walks the blocks of an array/map. A negative-count block carries its byte
// length, which decode_block_count has already checked against the remaining
// input, so the whole block is jumped in O(1); a positive-count block has to
// be walked item by item. (A negative block whose byte length disagrees with
// its items is not noticed: the items are not read. Valid encoders never emit
// one.)
template <typename SkipItem>
static void skip_blocks(uint8_t*& it, const DecodeCtx& ctx, size_t min_item_wire_size,
                        SkipItem&& skip_item) {
    for (;;) {
        int64_t block_bytes;
        const int64_t count = decode_block_count(it, ctx.end, min_item_wire_size, &block_bytes);
        if (count == 0) break;
        if (block_bytes >= 0) {
            it += block_bytes;
            continue;
        }
        for (int64_t i = 0; i < count; i++) skip_item();
    }
}

static void skip_union(SchemaItem* si, uint8_t*& it, const DecodeCtx& ctx) {
    SchemaItem* child = select_union_branch(si, it, ctx);
    if (child == nullptr) return;
    if (child->scalar_type >= 0 && child->obj_type == 0) {
        skip_scalar(child->scalar_type, it, ctx);
    } else {
        skipvalue(child, it, ctx);
    }
}

static void skip_array(SchemaItem* si, uint8_t*& it, const DecodeCtx& ctx);

static void skip_map(SchemaItem* si, uint8_t*& it, const DecodeCtx& ctx) {
    if (si->values_are_union) {
        skip_blocks(it, ctx, si->min_item_wire_size, [&] {
            skip_string(it, ctx); // key
            skip_union(si, it, ctx);
        });
    } else if (!si->has_child_items) {
        skip_blocks(it, ctx, si->min_item_wire_size, [&] {
            skip_string(it, ctx);
            skip_scalar(si->scalar_type, it, ctx);
        });
    } else {
        skip_blocks(it, ctx, si->min_item_wire_size, [&] {
            skip_string(it, ctx);
            skipvalue(si->childItems[0], it, ctx);
        });
    }
}

static void skip_array(SchemaItem* si, uint8_t*& it, const DecodeCtx& ctx) {
    if (!si->has_child_items) {
        const int st = get_scalar_type(si->obj_field);
        skip_blocks(it, ctx, si->min_item_wire_size, [&] { skip_scalar(st, it, ctx); });
    } else if (si->array_type == 1) {
        // Items are a multi-type union, each prefixed by its branch index.
        skip_blocks(it, ctx, si->min_item_wire_size, [&] {
            const int64_t type_index = decodeLong(it, ctx.end);
            const auto member =
                (type_index >= 0 && type_index <= INT_MAX)
                    ? si->array_multi_type_reverse.find(static_cast<int>(type_index))
                    : si->array_multi_type_reverse.end();
            if (member == si->array_multi_type_reverse.end()) {
                throw_union_index(type_index, 0, si->array_multi_type_reverse.size());
            }
            const std::string& eletype = member->second;
            if (eletype == "string" || eletype == "long" || eletype == "double") {
                skip_scalar(get_scalar_type(eletype), it, ctx);
            } else if (eletype == "null") {
                // no bytes
            } else if (eletype == "array") {
                skip_array(si->childItems[si->array_multi_type_child_index.at("array")], it, ctx);
            } else if (eletype == "record" || eletype == "map" || eletype == "enum") {
                skipvalue(si->childItems[si->array_multi_type_child_index.at(eletype)], it, ctx);
            } else {
                throw mkh_avro::AvroException(
                    "Array union: unresolved member type '" + eletype + "'", 10);
            }
        });
    } else if (si->childItems.size() == 1) {
        // Covers array<array<scalar>> as well: skipvalue on the inner array
        // takes the scalar branch above, like decode_array's explicit case.
        skip_blocks(it, ctx, si->min_item_wire_size,
                    [&] { skipvalue(si->childItems[0], it, ctx); });
    } else {
        throw mkh_avro::AvroException(
            "Decode: array shape not supported (see #41)", UNSUPPORTED_SHAPE_CODE);
    }
}

void skipvalue(SchemaItem* si, uint8_t*& it, const DecodeCtx& ctx) {
    switch (si->obj_type) {
        case 0:
            skip_scalar(si->scalar_type, it, ctx);
            break;
        case 1:
            skip_union(si, it, ctx);
            break;
        case 2:
            skip_array(si, it, ctx);
            break;
        case 3:
            for (SchemaItem* f : si->childItems) {
                if (field_is_decoded(f)) skipvalue(f, it, ctx);
            }
            break;
        case 4:
            skip_map(si, it, ctx);
            break;
        case 5: // enum: the symbol index, not range-checked when skipped
            decodeInt32(it, ctx.end);
            break;
        case 6: // fixed
            if (si->fixed_size < 0) {
                throw mkh_avro::AvroException(TRUNCATED_MSG, TRUNCATED_CODE);
            }
            skip_bytes(it, ctx, static_cast<uint64_t>(si->fixed_size));
            break;
        default:
            mkh_avro::throw_unknown_obj_type("skipvalue", si->obj_type);
    }
}

// Decodes the fields of record `si` that `proj` selects. Fields before the
// last selected one are walked (skipped or decoded); fields after it are only
// skipped when someone downstream still needs the cursor past this record.
ERL_NIF_TERM project(ErlNifEnv* env, SchemaItem* si, const Projection* proj, uint8_t*& it, const DecodeCtx& ctx) {
    static constexpr size_t STACK_CAP = 64;
    ERL_NIF_TERM stack_keys[STACK_CAP];
    ERL_NIF_TERM stack_vals[STACK_CAP];
    std::vector<ERL_NIF_TERM> heap_keys, heap_vals;
    ERL_NIF_TERM* keys = stack_keys;
    ERL_NIF_TERM* vals = stack_vals;
    if (proj->nwanted > STACK_CAP) {
        heap_keys.resize(proj->nwanted);
        heap_vals.resize(proj->nwanted);
        keys = heap_keys.data();
        vals = heap_vals.data();
    }
    size_t n = 0;

    const size_t nfields = si->childItems.size();
    for (size_t i = 0; i < proj->scan_end; i++) {
        SchemaItem* f = si->childItems[i];
        if (!field_is_decoded(f)) continue;
        const uint8_t w = proj->want[i];
        if (w == Projection::SKIP) {
            skipvalue(f, it, ctx);
            continue;
        }
        const size_t at = proj->key_slot.empty() ? n : proj->key_slot[i];
        const auto len = f->obj_name.length();
        unsigned char* key_data = enif_make_new_binary(env, len, &keys[at]);
        memcpy(key_data, f->obj_name.data(), len);
        vals[at] = (w == Projection::WHOLE)
                      ? decodevalue(env, f, it, ctx)
                      : project_value(env, f, proj->sub[i], it, ctx);
        n++;
    }
    if (proj->tail_needed) {
        for (size_t i = proj->scan_end; i < nfields; i++) {
            if (field_is_decoded(si->childItems[i])) skipvalue(si->childItems[i], it, ctx);
        }
    }

    if (n == 0) return enif_make_new_map(env);
    ERL_NIF_TERM ret;
    if (!enif_make_map_from_arrays(env, keys, vals, n, &ret)) {
        throw mkh_avro::AvroException("Record decode: duplicate field name", 12);
    }
    return ret;
}

// Reaches the record a sub-spec applies to through the wrappers the spec
// compiler allows: the record itself, a union holding it, an array of it, or
// a union holding that array. A null union branch is `undefined`, as in a full
// decode.
ERL_NIF_TERM project_value(ErlNifEnv* env, SchemaItem* si, const Projection* proj, uint8_t*& it, const DecodeCtx& ctx) {
    switch (si->obj_type) {
        case 3:
            return project(env, si, proj, it, ctx);
        case 1: {
            SchemaItem* child = select_union_branch(si, it, ctx);
            if (child == nullptr) return atom_undefined(env);
            return project_value(env, child, proj, it, ctx);
        }
        case 2: {
            std::vector<ERL_NIF_TERM> items;
            for (;;) {
                const int64_t count = decode_block_count(it, ctx.end, si->min_item_wire_size);
                if (count == 0) break;
                for (int64_t i = 0; i < count; i++) {
                    items.push_back(project(env, si->childItems[0], proj, it, ctx));
                }
            }
            return enif_make_list_from_array(env, items.data(), items.size());
        }
        default:
            // compile_projection only builds sub-projections for the shapes above.
            throw mkh_avro::AvroException("Projection: unexpected schema shape", 18);
    }
}

}
